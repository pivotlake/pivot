//! Sales on their way to the worker that has their customer. Sales to one customer in one of the
//! two years that are read one after the other are added up first, and go as one entry: the key
//! of the customer, the year, and the sum of the half amounts of these sales.

use super::float_sums::{
    add_sums, group_without_values_has_no_floats, is_sum_of, one_float_is_its_sum, sum_of_two_sums,
    total_value,
};
use super::possible_totals::is_float_sum;
use super::row_facts::values_with_a_row;
use super::year_totals::key_count;
use sql_semantics::facts::aggregated_values::floats_have_the_value_of_each_row;
use sql_semantics::pipeline::channels;
use sql_semantics::sql::aggregate::{find_floats, has_values};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use dispatch::WorkerIdOutput;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Sales to one customer in one of the two years, added up.
#[derive(Clone, Copy)]
pub struct HalfEntry {
    /// The key of the customer.
    pub customer: u32,
    /// 0 for the first of the two years, and 1 for the second.
    pub year: u8,
    /// False if the half amount is NULL for each of the sales.
    pub has_value: bool,
    /// The half amounts added up, if one of them is not NULL.
    pub total: f64,
}

/// The half amount of a sale as SQL has it, where `None` is NULL.
pub open spec fn half_value(half: Option<f64>) -> Value {
    match half {
        Some(half) => Value::Float(half),
        None => Value::Null,
    }
}

/// The half amounts of some sales that are not NULL, each as often as it is there.
pub open spec fn floats_in(halves: Seq<Option<f64>>) -> Multiset<Value>
    decreases halves.len(),
{
    if halves.len() == 0 {
        Multiset::empty()
    } else {
        match halves.last() {
            Some(half) => floats_in(halves.drop_last()).insert(Value::Float(half)),
            None => floats_in(halves.drop_last()),
        }
    }
}

/// Whether the half amount is not NULL for one of some sales.
pub open spec fn is_any_known(halves: Seq<Option<f64>>) -> bool {
    exists|i: int| 0 <= i < halves.len() && #[trigger] halves[i] is Some
}

/// Whether the entry is what the sales with these half amounts come to. There is at least one.
pub open spec fn is_entry_of(entry: HalfEntry, halves: Seq<Option<f64>>) -> bool {
    &&& halves.len() > 0
    &&& entry.has_value == is_any_known(halves)
    &&& entry.has_value ==> is_sum_of(entry.total, floats_in(halves))
}

/// A sale as the plan adds it up: the customer, the half amount and the year.
pub open spec fn sale_row(customer: int, half: Option<f64>, year: Value) -> Row {
    seq![Value::Integer(customer), half_value(half), year]
}

/// Sales to one customer in one year with these half amounts, as the plan adds them up.
pub open spec fn sale_rows(customer: int, year: Value, halves: Seq<Option<f64>>) -> Seq<Row> {
    halves.map_values(|one: Option<f64>| sale_row(customer, one, year))
}

/// The sales of an entry, as the plan adds them up.
pub open spec fn entry_rows(entry: HalfEntry, halves: Seq<Option<f64>>, years: Seq<Value>) -> Rows {
    sale_rows(entry.customer as int, years[entry.year as int], halves).to_multiset()
}

/// The sales of entries, as the plan adds them up. `halves` has the half amounts of the sales
/// of each entry.
pub open spec fn rows_of_entries(
    entries: Seq<HalfEntry>,
    halves: Seq<Seq<Option<f64>>>,
    years: Seq<Value>,
) -> Rows
    decreases entries.len(),
{
    if entries.len() == 0 || halves.len() != entries.len() {
        Multiset::empty()
    } else {
        rows_of_entries(entries.drop_last(), halves.drop_last(), years).add(
            entry_rows(entries.last(), halves.last(), years),
        )
    }
}

/// One more entry adds its sales.
pub proof fn one_more_entry_adds_its_rows(
    entries: Seq<HalfEntry>,
    halves: Seq<Seq<Option<f64>>>,
    years: Seq<Value>,
    entry: HalfEntry,
    halves_of_entry: Seq<Option<f64>>,
)
    requires
        halves.len() == entries.len(),
    ensures
        rows_of_entries(entries.push(entry), halves.push(halves_of_entry), years)
            == rows_of_entries(entries, halves, years).add(
            entry_rows(entry, halves_of_entry, years),
        ),
{
    assert(entries.push(entry).drop_last() =~= entries);
    assert(halves.push(halves_of_entry).drop_last() =~= halves);
}

/// One more sale to the customer in the year adds one row, and its half amount if that is not
/// NULL.
pub proof fn one_more_sale_adds_its_row(
    customer: int,
    year: Value,
    halves: Seq<Option<f64>>,
    one: Option<f64>,
)
    ensures
        sale_rows(customer, year, halves.push(one)).to_multiset() == sale_rows(
            customer,
            year,
            halves,
        ).to_multiset().insert(sale_row(customer, one, year)),
        floats_in(halves.push(one)) == match one {
            Some(half) => floats_in(halves).insert(Value::Float(half)),
            None => floats_in(halves),
        },
        is_any_known(halves.push(one)) == (is_any_known(halves) || one is Some),
{
    let more = halves.push(one);
    let row = sale_row(customer, one, year);
    assert(sale_rows(customer, year, more) =~= sale_rows(customer, year, halves).push(row));
    assert(more.drop_last() =~= halves);
    if is_any_known(halves) {
        let i = choose|i: int| 0 <= i < halves.len() && #[trigger] halves[i] is Some;
        assert(more[i] is Some);
    }
    if one is Some {
        assert(more[halves.len() as int] is Some);
    }
    if is_any_known(more) {
        let i = choose|i: int| 0 <= i < more.len() && #[trigger] more[i] is Some;
        if i < halves.len() {
            assert(halves[i] is Some);
        }
    }
}

/// What sales to one customer in one year are, and which floats the plan adds up for them.
pub proof fn sales_add_up(customer: int, year: Value, halves: Seq<Option<f64>>)
    ensures
        ({
            let rows = sale_rows(customer, year, halves).to_multiset();
            &&& rows.len() == halves.len()
            &&& find_floats(Expression::Column(1), rows) == floats_in(halves)
            &&& has_values(Expression::Column(1), rows) == is_any_known(halves)
            &&& forall|row: Row| #[trigger]
                rows.count(row) > 0 ==> row.len() == 3 && row[0] == Value::Integer(customer)
                    && row[2] == year
        }),
    decreases halves.len(),
{
    let argument = Expression::Column(1);
    let rows = sale_rows(customer, year, halves).to_multiset();
    if halves.len() == 0 {
        assert(rows =~= Multiset::<Row>::empty());
        assert(!has_values(argument, rows));
        group_without_values_has_no_floats(argument, rows);
    } else {
        let earlier = halves.drop_last();
        let one = halves.last();
        let row = sale_row(customer, one, year);
        let earlier_rows = sale_rows(customer, year, earlier).to_multiset();
        sales_add_up(customer, year, earlier);
        assert(earlier.push(one) =~= halves);
        one_more_sale_adds_its_row(customer, year, earlier, one);
        assert(evaluate(argument, row) == half_value(one));
        floats_have_the_value_of_each_row(argument, earlier_rows, row);
        values_with_a_row(argument, earlier_rows, row);
        assert forall|other: Row| #[trigger] rows.count(other) > 0 implies other.len() == 3
            && other[0] == Value::Integer(customer) && other[2] == year by {
            if other != row {
                assert(earlier_rows.count(other) > 0);
            }
        }
    }
}

/// Sales whose half amounts are all NULL have no floats.
proof fn unknown_halves_have_no_floats(halves: Seq<Option<f64>>)
    requires
        !is_any_known(halves),
    ensures
        floats_in(halves) == Multiset::<Value>::empty(),
    decreases halves.len(),
{
    if halves.len() > 0 {
        let earlier = halves.drop_last();
        assert(halves[halves.len() - 1] is None);
        if is_any_known(earlier) {
            let i = choose|i: int| 0 <= i < earlier.len() && #[trigger] earlier[i] is Some;
            assert(halves[i] is Some);
        }
        unknown_halves_have_no_floats(earlier);
    }
}

/// The total of an entry is a right sum of the half amounts of its sales.
pub proof fn entry_has_a_right_total(entry: HalfEntry, halves: Seq<Option<f64>>, years: Seq<Value>)
    requires
        is_entry_of(entry, halves),
    ensures
        entry_rows(entry, halves, years).len() > 0,
        is_float_sum(
            Expression::Column(1),
            entry_rows(entry, halves, years),
            total_value(entry.has_value, entry.total),
        ),
{
    sales_add_up(entry.customer as int, years[entry.year as int], halves);
}

impl HalfEntry {
    /// One sale to a customer in a year.
    #[inline(always)]
    pub fn create(customer: u32, year: u8, half: Option<f64>) -> (entry: Self)
        ensures
            entry.customer == customer,
            entry.year == year,
            is_entry_of(entry, seq![half]),
    {
        let entry = match half {
            Some(half) => HalfEntry { customer, year, has_value: true, total: half },
            None => HalfEntry { customer, year, has_value: false, total: 0.0 },
        };
        proof {
            let halves = seq![half];
            let nothing = Seq::<Option<f64>>::empty();
            assert(nothing.push(half) =~= halves);
            one_more_sale_adds_its_row(customer as int, Value::Null, nothing, half);
            assert(!is_any_known(nothing));
            if let Some(value) = half {
                one_float_is_its_sum(value);
                assert(floats_in(nothing) =~= Multiset::<Value>::empty());
                assert(Multiset::<Value>::empty().insert(Value::Float(value))
                    =~= Multiset::singleton(Value::Float(value)));
            }
        }
        entry
    }

    /// The same sales with one more to the same customer in the same year.
    #[inline(always)]
    pub fn add_sale(self, half: Option<f64>, Ghost(halves): Ghost<Seq<Option<f64>>>) -> (entry: Self)
        requires
            is_entry_of(self, halves),
        ensures
            entry.customer == self.customer,
            entry.year == self.year,
            is_entry_of(entry, halves.push(half)),
    {
        let entry = match half {
            Some(half) => {
                let (has_value, total) = add_sums(self.has_value, self.total, true, half);
                HalfEntry { customer: self.customer, year: self.year, has_value, total }
            },
            None => self,
        };
        proof {
            one_more_sale_adds_its_row(self.customer as int, Value::Null, halves, half);
            if let Some(value) = half {
                let one = Multiset::singleton(Value::Float(value));
                one_float_is_its_sum(value);
                if self.has_value {
                    sum_of_two_sums(self.total, floats_in(halves), value, one);
                    assert(floats_in(halves).add(one) =~= floats_in(halves).insert(
                        Value::Float(value),
                    ));
                } else {
                    unknown_halves_have_no_floats(halves);
                    assert(Multiset::<Value>::empty().insert(Value::Float(value)) =~= one);
                }
            }
        }
        entry
    }
}

/// Whether the customer of the entry is one of the worker `owner`.
pub open spec fn is_entry_for(entry: HalfEntry, owner: int, worker_count: int) -> bool {
    &&& entry.year < 2
    &&& entry.customer < key_count()
    &&& entry.customer as int % worker_count == owner
}

/// Whether each entry is what its sales come to, for a customer of the worker `owner`.
pub open spec fn are_entries_for(
    entries: Seq<HalfEntry>,
    halves: Seq<Seq<Option<f64>>>,
    owner: int,
    worker_count: int,
) -> bool {
    &&& halves.len() == entries.len()
    &&& forall|i: int|
        0 <= i < entries.len() ==> is_entry_for(#[trigger] entries[i], owner, worker_count)
            && is_entry_of(entries[i], halves[i])
}

/// Every sale of the entries is to a customer of their worker.
pub proof fn sales_of_entries_are_for_their_worker(
    entries: Seq<HalfEntry>,
    halves: Seq<Seq<Option<f64>>>,
    years: Seq<Value>,
    owner: int,
    worker_count: int,
)
    requires
        are_entries_for(entries, halves, owner, worker_count),
    ensures
        forall|row: Row| #[trigger]
            rows_of_entries(entries, halves, years).count(row) > 0 ==> row[0] is Integer
                && row[0]->Integer_0 % worker_count == owner,
    decreases entries.len(),
{
    if entries.len() > 0 {
        let (earlier, earlier_halves) = (entries.drop_last(), halves.drop_last());
        assert(are_entries_for(earlier, earlier_halves, owner, worker_count)) by {
            assert forall|i: int| 0 <= i < earlier.len() implies is_entry_for(
                #[trigger] earlier[i],
                owner,
                worker_count,
            ) && is_entry_of(earlier[i], earlier_halves[i]) by {
                assert(is_entry_for(entries[i], owner, worker_count));
            }
        }
        sales_of_entries_are_for_their_worker(earlier, earlier_halves, years, owner, worker_count);
        let last = entries.last();
        let customer = last.customer as int;
        let earlier_rows = rows_of_entries(earlier, earlier_halves, years);
        let last_rows = entry_rows(last, halves.last(), years);
        sales_add_up(customer, years[last.year as int], halves.last());
        assert(is_entry_for(entries[entries.len() - 1], owner, worker_count));
        assert(rows_of_entries(entries, halves, years) == earlier_rows.add(last_rows));
        assert forall|row: Row| #[trigger]
            rows_of_entries(entries, halves, years).count(row) > 0 implies row[0] is Integer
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
    pub entries: Vec<HalfEntry>,
    /// The half amounts of the sales of each entry, where `None` is NULL.
    pub halves: Ghost<Seq<Seq<Option<f64>>>>,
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
        &&& are_entries_for(self.entries@, self.halves@, self.owner as int, worker_count)
    }
}

/// The sales of a chunk, as the plan adds them up.
pub open spec fn rows_in_chunk(years: Seq<Value>) -> spec_fn(SalesChunk) -> Rows {
    |chunk: SalesChunk| rows_of_entries(chunk.entries@, chunk.halves@, years)
}

/// The same if the chunk has sales of `kind`, and otherwise nothing.
pub open spec fn rows_if_kind(chunk: SalesChunk, kind: int, years: Seq<Value>) -> Rows {
    if chunk.kind == kind {
        rows_of_entries(chunk.entries@, chunk.halves@, years)
    } else {
        Multiset::empty()
    }
}

pub open spec fn rows_of_kind(kind: int, years: Seq<Value>) -> spec_fn(SalesChunk) -> Rows {
    |chunk: SalesChunk| rows_if_kind(chunk, kind, years)
}

} // verus!
