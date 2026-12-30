//! The operator that sums up sales: every worker looks up the date of the facts it gets, and
//! adds their prices to the sums of the date's week and day. Facts that follow each other with
//! the same date are added at once. When no fact comes any more, the worker sends its sums.

use super::date_bounds::DateBounds;
use super::date_lookup::{DateLookup, DayNames, are_date_batches, is_entry_of};
use super::key_bounds::publish_bounds_of_dates;
use super::sales_by_day::{
    fact_types, fact_without_date_is_no_sale, facts_with_one_date_are_its_sales,
    facts_without_date_are_no_sales, is_date_row, is_fact_row, is_sale_row, join_sales, more_facts,
    no_facts_have_no_sales, price, sale_of,
};
use super::week_sums::{PartialSums, class_of, rows_summed, rows_without_values_add_nothing};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column::{Column, SliceValue, is_marked};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::aggregate::sum;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The sales that the facts of a batch are.
pub open spec fn rows_to_sum(dates: Rows) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| join_sales(rows_in()(batch), dates)
}

/// Sends sums of the sales that the facts it took in are, with each sale in one of them.
pub open spec fn sums_sales(dates: Rows, names: Seq<Value>) -> OperatorDefinition<
    RecordBatch,
    PartialSums,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == fact_types()
                &&& forall|i: int| 0 <= i < item.rows().len() ==> is_fact_row(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, PartialSums>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(names)
                &&& is_finished ==> rows_of_items(sent, rows_summed()) == rows_of_items(
                    items_taken(history),
                    rows_to_sum(dates),
                )
            },
    }
}

/// The price with these digits, which is NULL if there are none.
spec fn price_value(digits: Option<i64>) -> Value {
    match digits {
        Some(digits) => Value::Decimal { digits: digits as int, scale: 2 },
        None => Value::Null,
    }
}

/// The sales with a price.
spec fn priced_sales(sales: Seq<Row>) -> Rows {
    sales.to_multiset().filter(|sale: Row| sale[0] != Value::Null)
}

/// The sales without a price.
spec fn unpriced_sales(sales: Seq<Row>) -> Rows {
    sales.to_multiset().filter(|sale: Row| sale[0] == Value::Null)
}

/// The value of a row, which is read from `values` where the column has no NULL.
#[inline]
fn read_value<'a, T: SliceValue<'a> + Copy>(
    column: &'a Column<'a, T>,
    values: &[T],
    has_nulls: bool,
    row: u32,
) -> (value: Option<T>)
    requires
        row < column@.len(),
        values.len() == column@.len(),
        forall|r: int|
            0 <= r < values.len() && column@[r] is Some ==> #[trigger] values[r]
                == column@[r]->Some_0,
        !has_nulls ==> forall|r: int| 0 <= r < column@.len() ==> #[trigger] column@[r] is Some,
    ensures
        value == column@[row as int],
{
    if has_nulls {
        column.read(row)
    } else {
        Some(values[row as usize])
    }
}

/// How many dates are compared at once to find the end of a run.
const DATES_AT_ONCE: u32 = 32;

/// Where the rows end that follow the row `start` and have its date.
fn find_end_of_run<'a>(
    date_column: &'a Column<'a, i32>,
    date_values: &[i32],
    dates_have_nulls: bool,
    start: u32,
    date: i32,
) -> (end: u32)
    requires
        start < date_column@.len() <= u32::MAX,
        date_values.len() == date_column@.len(),
        forall|r: int|
            0 <= r < date_values.len() && date_column@[r] is Some ==> #[trigger] date_values[r]
                == date_column@[r]->Some_0,
        !dates_have_nulls ==> forall|r: int|
            0 <= r < date_column@.len() ==> #[trigger] date_column@[r] is Some,
        date_column@[start as int] == Some(date),
    ensures
        start < end <= date_column@.len(),
        forall|r: int| start <= r < end ==> #[trigger] date_column@[r] == Some(date),
{
    let row_count = date_values.len() as u32;
    let mut end = start + 1;
    if dates_have_nulls {
        while end < row_count
            invariant
                row_count == date_column@.len(),
                start < end <= row_count,
                forall|r: int| start <= r < end ==> #[trigger] date_column@[r] == Some(date),
            decreases row_count - end,
        {
            match date_column.read(end) {
                Some(other) => {
                    if other != date {
                        return end;
                    }
                },
                None => {
                    return end;
                },
            }
            end += 1;
        }
    } else {
        // Most runs are long, and comparing a fixed number of dates takes no branch for each.
        let mut is_same_date = true;
        while is_same_date && row_count - end >= DATES_AT_ONCE
            invariant
                row_count == date_column@.len(),
                date_values.len() == date_column@.len(),
                start < end <= row_count,
                forall|r: int|
                    0 <= r < date_values.len() && date_column@[r] is Some
                        ==> #[trigger] date_values[r] == date_column@[r]->Some_0,
                forall|r: int| 0 <= r < date_column@.len() ==> #[trigger] date_column@[r] is Some,
                forall|r: int| start <= r < end ==> #[trigger] date_column@[r] == Some(date),
            decreases row_count - end + if is_same_date { 1int } else { 0int },
        {
            let next = slice_subrange(date_values, end as usize, (end + DATES_AT_ONCE) as usize);
            let mut same_count = 0u32;
            for i in 0..DATES_AT_ONCE as usize
                invariant
                    next.len() == DATES_AT_ONCE,
                    same_count <= i,
                    same_count == i ==> forall|j: int| 0 <= j < i ==> #[trigger] next[j] == date,
            {
                if next[i] == date {
                    same_count += 1;
                }
            }
            if same_count == DATES_AT_ONCE {
                proof {
                    assert forall|r: int| end <= r < end + DATES_AT_ONCE implies #[trigger] date_column@[r]
                        == Some(date) by {
                        assert(next[r - end] == date_values[r]);
                        assert(date_column@[r] is Some);
                    }
                }
                end += DATES_AT_ONCE;
            } else {
                is_same_date = false;
            }
        }
        while end < row_count && date_values[end as usize] == date
            invariant
                row_count == date_column@.len(),
                date_values.len() == date_column@.len(),
                start < end <= row_count,
                forall|r: int|
                    0 <= r < date_values.len() && date_column@[r] is Some
                        ==> #[trigger] date_values[r] == date_column@[r]->Some_0,
                forall|r: int| 0 <= r < date_column@.len() ==> #[trigger] date_column@[r] is Some,
                forall|r: int| start <= r < end ==> #[trigger] date_column@[r] == Some(date),
            decreases row_count - end,
        {
            assert(date_column@[end as int] is Some);
            end += 1;
        }
    }
    end
}

/// How many of some sales have a price, how many have none, and the sum of the prices. The sum
/// has room for the prices of every row that a batch can have.
struct RunSums {
    priced: u64,
    unpriced: u64,
    total: i128,
}

impl RunSums {
    spec fn are_of(&self, sales: Seq<Row>) -> bool {
        &&& self.priced == priced_sales(sales).len()
        &&& self.unpriced == unpriced_sales(sales).len()
        &&& self.total == sum(price(), priced_sales(sales))
        &&& self.priced + self.unpriced == sales.len()
        &&& -sales.len() * 0x8000_0000_0000_0000 <= self.total <= sales.len()
            * 0x8000_0000_0000_0000
    }

    fn create() -> (sums: Self)
        ensures
            sums.are_of(Seq::empty()),
    {
        let ghost none = Seq::<Row>::empty();
        assert(priced_sales(none) =~= Multiset::empty());
        assert(unpriced_sales(none) =~= Multiset::empty());
        RunSums { priced: 0, unpriced: 0, total: 0 }
    }

    /// Adds the sale `sales[k]`, whose price has these digits.
    #[inline]
    fn add_price(&mut self, digits: Option<i64>, sales: Ghost<Seq<Row>>, k: Ghost<int>)
        requires
            0 <= k@ < sales@.len() <= u32::MAX,
            old(self).are_of(sales@.take(k@)),
            sales@[k@].len() == 3,
            sales@[k@][0] == price_value(digits),
        ensures
            final(self).are_of(sales@.take(k@ + 1)),
    {
        proof {
            let sale = sales@[k@];
            let (before, after) = (sales@.take(k@), sales@.take(k@ + 1));
            assert(after =~= before.push(sale));
            assert(after.to_multiset() =~= before.to_multiset().insert(sale));
            if digits is Some {
                assert(priced_sales(after) =~= priced_sales(before).insert(sale));
                assert(unpriced_sales(after) =~= unpriced_sales(before));
                sum_adds_a_row(price(), priced_sales(before), sale);
            } else {
                assert(priced_sales(after) =~= priced_sales(before));
                assert(unpriced_sales(after) =~= unpriced_sales(before).insert(sale));
            }
        }
        match digits {
            Some(digits) => {
                self.priced += 1;
                self.total += digits as i128;
            },
            None => {
                self.unpriced += 1;
            },
        }
    }
}

/// Sums up the prices of the rows from `start` to `end`, which are those of `sales`.
fn sum_run<'a>(
    digit_column: &'a Column<'a, i64>,
    digit_values: &[i64],
    prices_have_nulls: bool,
    start: u32,
    end: u32,
    sales: Ghost<Seq<Row>>,
) -> (sums: RunSums)
    requires
        start <= end <= digit_column@.len(),
        digit_values.len() == digit_column@.len(),
        forall|r: int|
            0 <= r < digit_values.len() && digit_column@[r] is Some ==> #[trigger] digit_values[r]
                == digit_column@[r]->Some_0,
        !prices_have_nulls ==> forall|r: int|
            0 <= r < digit_column@.len() ==> #[trigger] digit_column@[r] is Some,
        sales@.len() == end - start,
        forall|k: int|
            0 <= k < sales@.len() ==> (#[trigger] sales@[k]).len() == 3 && sales@[k][0]
                == price_value(digit_column@[start + k]),
    ensures
        sums.are_of(sales@),
{
    let mut sums = RunSums::create();
    let mut row = start;
    assert(sales@.take(0) =~= Seq::<Row>::empty());
    if prices_have_nulls {
        while row < end
            invariant
                start <= row <= end <= digit_column@.len(),
                digit_values.len() == digit_column@.len(),
                forall|r: int|
                    0 <= r < digit_values.len() && digit_column@[r] is Some
                        ==> #[trigger] digit_values[r] == digit_column@[r]->Some_0,
                sales@.len() == end - start,
                forall|k: int|
                    0 <= k < sales@.len() ==> (#[trigger] sales@[k]).len() == 3 && sales@[k][0]
                        == price_value(digit_column@[start + k]),
                sums.are_of(sales@.take(row - start)),
            decreases end - row,
        {
            if end - row >= 8 && digit_column.mark_values(row as usize) == u8::MAX {
                let ghost marks = u8::MAX;
                assert(forall|i: u8| i < 8 ==> #[trigger] ((marks >> i) & 1) == 1) by (bit_vector)
                    requires
                        marks == 255u8,
                ;
                for i in 0..8u32
                    invariant
                        start <= row,
                        row + 8 <= end <= digit_column@.len(),
                        digit_values.len() == digit_column@.len(),
                        forall|r: int|
                            0 <= r < digit_values.len() && digit_column@[r] is Some
                                ==> #[trigger] digit_values[r] == digit_column@[r]->Some_0,
                        sales@.len() == end - start,
                        forall|k: int|
                            0 <= k < sales@.len() ==> (#[trigger] sales@[k]).len() == 3
                                && sales@[k][0] == price_value(digit_column@[start + k]),
                        forall|j: int| 0 <= j < 8 ==> #[trigger] is_marked(marks, j),
                        forall|j: int|
                            0 <= j < 8 ==> #[trigger] is_marked(marks, j) == (digit_column@[row
                                + j] is Some),
                        sums.are_of(sales@.take(row - start + i)),
                {
                    let ghost k = row - start + i;
                    assert(is_marked(marks, i as int));
                    assert(digit_column@[row + i] is Some);
                    assert(sales@[k][0] == price_value(digit_column@[start + k]));
                    sums.add_price(Some(digit_values[(row + i) as usize]), sales, Ghost(k));
                }
                row += 8;
            } else {
                let ghost k = row - start;
                assert(sales@[k][0] == price_value(digit_column@[start + k]));
                sums.add_price(digit_column.read(row), sales, Ghost(k));
                row += 1;
            }
        }
    } else {
        while row < end
            invariant
                start <= row <= end <= digit_column@.len(),
                digit_values.len() == digit_column@.len(),
                forall|r: int|
                    0 <= r < digit_values.len() && digit_column@[r] is Some
                        ==> #[trigger] digit_values[r] == digit_column@[r]->Some_0,
                forall|r: int| 0 <= r < digit_column@.len() ==> #[trigger] digit_column@[r] is Some,
                sales@.len() == end - start,
                forall|k: int|
                    0 <= k < sales@.len() ==> (#[trigger] sales@[k]).len() == 3 && sales@[k][0]
                        == price_value(digit_column@[start + k]),
                sums.are_of(sales@.take(row - start)),
            decreases end - row,
        {
            let ghost k = row - start;
            assert(digit_column@[row as int] is Some);
            assert(sales@[k][0] == price_value(digit_column@[start + k]));
            sums.add_price(Some(digit_values[row as usize]), sales, Ghost(k));
            row += 1;
        }
    }
    assert(sales@.take(sales@.len() as int) =~= sales@);
    sums
}

/// Adds the sales that the facts of a batch are. Facts that follow each other with the same date
/// are looked up and added at once.
fn add_facts(
    partial: &mut PartialSums,
    lookup: &DateLookup,
    batch: &RecordBatch,
    dates: Ghost<Rows>,
    names: Ghost<Seq<Value>>,
) -> (result: Result<(), UnaryError>)
    requires
        old(partial).is_right(names@),
        old(partial).weeks == lookup.weeks(),
        lookup.is_right(dates@, names@),
        batch.column_types() == fact_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_fact_row(#[trigger] batch.rows()[i]),
    ensures
        result is Ok ==> {
            &&& final(partial).is_right(names@)
            &&& final(partial).weeks == old(partial).weeks
            &&& final(partial).sales@ == old(partial).sales@.add(
                join_sales(batch.rows().to_multiset(), dates@),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost before = partial.sales@;
    let ghost price_type = fact_types()[1];
    let with_digits = batch.reinterpret_column(1, Type::Int64)?;
    let date_column = batch.read_column::<i32>(0);
    let digit_column = with_digits.read_column::<i64>(1);
    let (date_values, digit_values) = (date_column.as_slice(), digit_column.as_slice());
    let (dates_have_nulls, prices_have_nulls) = (date_column.has_nulls(), digit_column.has_nulls());
    let row_count = batch.count_rows();
    proof {
        lookup.weeks_are_right(dates@, names@);
        no_facts_have_no_sales(dates@);
        assert(rows.take(0) =~= Seq::<Row>::empty());
        assert(before.add(join_sales(rows.take(0).to_multiset(), dates@)) =~= before);
        assert forall|j: int| 0 <= j < rows.len() implies (#[trigger] rows[j])[1] == price_value(
            digit_column@[j],
        ) by {
            assert(is_fact_row(rows[j]));
            let changed = with_digits.rows()[j];
            assert(changed == rows[j].update(1, reinterpret(rows[j][1], price_type, Type::Int64)));
            assert(changed[1] == value_or_null(digit_column@[j]));
        }
    }
    let mut row: u32 = 0;
    while row < row_count
        invariant
            row <= row_count,
            row_count == rows.len(),
            date_column@.len() == rows.len(),
            digit_column@.len() == rows.len(),
            date_values.len() == rows.len(),
            digit_values.len() == rows.len(),
            forall|r: int|
                0 <= r < rows.len() && date_column@[r] is Some ==> #[trigger] date_values[r]
                    == date_column@[r]->Some_0,
            forall|r: int|
                0 <= r < rows.len() && digit_column@[r] is Some ==> #[trigger] digit_values[r]
                    == digit_column@[r]->Some_0,
            !dates_have_nulls ==> forall|r: int|
                0 <= r < rows.len() ==> #[trigger] date_column@[r] is Some,
            !prices_have_nulls ==> forall|r: int|
                0 <= r < rows.len() ==> #[trigger] digit_column@[r] is Some,
            forall|j: int|
                0 <= j < rows.len() ==> {
                    &&& is_fact_row(#[trigger] rows[j])
                    &&& rows[j][0] == value_or_null(date_column@[j])
                    &&& rows[j][1] == price_value(digit_column@[j])
                },
            forall|date: Row| #[trigger] dates@.count(date) > 0 ==> is_date_row(date),
            lookup.is_right(dates@, names@),
            partial.is_right(names@),
            partial.weeks == lookup.weeks(),
            partial.sales@ == before.add(join_sales(rows.take(row as int).to_multiset(), dates@)),
        decreases row_count - row,
    {
        let ghost sales_earlier = partial.sales@;
        let Some(date) = read_value(&date_column, date_values, dates_have_nulls, row) else {
            proof {
                let fact = rows[row as int];
                let one = Multiset::singleton(fact);
                assert(rows.take(row + 1) =~= rows.take(row as int).push(fact));
                assert(rows.take(row + 1).to_multiset() =~= rows.take(row as int).to_multiset().add(
                    one,
                ));
                more_facts(rows.take(row as int).to_multiset(), one, dates@);
                fact_without_date_is_no_sale(fact, dates@);
                assert(partial.sales@ =~= before.add(
                    join_sales(rows.take(row + 1).to_multiset(), dates@),
                ));
            }
            row += 1;
            continue;
        };
        let end = find_end_of_run(&date_column, date_values, dates_have_nulls, row, date);
        let ghost facts = rows.subrange(row as int, end as int);
        proof {
            assert(rows.take(end as int) =~= rows.take(row as int) + facts);
            vstd::seq_lib::lemma_multiset_commutative(rows.take(row as int), facts);
            more_facts(rows.take(row as int).to_multiset(), facts.to_multiset(), dates@);
            assert forall|i: int| 0 <= i < facts.len() implies is_fact_row(#[trigger] facts[i])
                && facts[i][0] == Value::Integer(date as int) by {
                assert(facts[i] == rows[row + i]);
                assert(date_column@[row + i] == Some(date));
            }
        }
        let (found, date_row) = lookup.find(date, dates, names);
        match found {
            Some(entry) => {
                let ghost sales = facts.map_values(|fact: Row| sale_of(fact, date_row@));
                proof {
                    assert(is_entry_of(
                        entry,
                        date_row@,
                        date as int,
                        lookup.weeks(),
                        dates@,
                        names@,
                    ));
                    assert(dates@.count(date_row@) > 0);
                    assert(is_date_row(date_row@));
                    facts_with_one_date_are_its_sales(facts, date_row@, dates@);
                    assert forall|k: int| 0 <= k < sales.len() implies (#[trigger] sales[k]).len()
                        == 3 && sales[k][0] == price_value(digit_column@[row + k]) by {
                        assert(facts[k] == rows[row + k]);
                    }
                }
                let sums = sum_run(
                    &digit_column,
                    digit_values,
                    prices_have_nulls,
                    row,
                    end,
                    Ghost(sales),
                );
                if sums.total < i64::MIN as i128 || sums.total > i64::MAX as i128 {
                    return Err(create_error("a sum of prices does not fit into 64 bits"));
                }
                let ghost (priced, unpriced) = (priced_sales(sales), unpriced_sales(sales));
                proof {
                    assert forall|sale: Row| #[trigger] sales.to_multiset().count(sale) > 0 implies {
                        &&& is_sale_row(sale)
                        &&& partial.weeks.key_of(entry.group as int) == seq![sale[1]]
                        &&& sale[0] != Value::Null ==> class_of(names@, sale) == entry.day
                        &&& sale[0] == Value::Null ==> class_of(names@, sale) == 7
                        &&& evaluate(price(), sale) == sale[0]
                    } by {
                        assert(sales.contains(sale));
                        let k = sales.index_of(sale);
                        assert(is_fact_row(facts[k]));
                        assert(sale == sale_of(facts[k], date_row@));
                    }
                    rows_without_values_add_nothing(price(), unpriced);
                }
                partial.add_sales(
                    entry.group as usize,
                    entry.day,
                    sums.priced,
                    sums.total as i64,
                    Ghost(priced),
                    names,
                )?;
                partial.add_sales(entry.group as usize, 7, sums.unpriced, 0, Ghost(unpriced), names)?;
                proof {
                    assert(priced.add(unpriced) =~= sales.to_multiset());
                    assert(partial.sales@ =~= sales_earlier.add(sales.to_multiset()));
                }
            },
            None => {
                proof {
                    facts_without_date_are_no_sales(facts, dates@);
                }
            },
        }
        proof {
            assert(partial.sales@ =~= before.add(
                join_sales(rows.take(end as int).to_multiset(), dates@),
            ));
        }
        row = end;
    }
    assert(rows.take(rows.len() as int) =~= rows);
    Ok(())
}

pub struct SumSales {
    names: DayNames,
    /// `None` if the dates cannot be looked up: two of them have the same key, or their keys
    /// or weeks are too far apart.
    lookup: Option<DateLookup>,
    /// `None` until the first batch, and after the sums were sent.
    partial: Option<PartialSums>,
    is_sent: bool,
    /// Why the first and the last date could not be published, until a call fails with it.
    failure: Option<UnaryError>,
    dates: Ghost<Rows>,
    history: Ghost<Seq<Taken<RecordBatch, PartialSums>>>,
}

impl SumSales {
    /// The operator for the dates in `batches`, which is everything that the chain of the
    /// dates sent. It publishes the first and the last of them for the scans of the sales.
    pub fn create(
        batches: AllSent<RecordBatch>,
        names: DayNames,
        bounds: DateBounds,
        dates: Ghost<Rows>,
    ) -> (operator: Self)
        requires
            are_date_batches(batches@, dates@),
            names.is_right(),
            bounds.are_of(dates@),
        ensures
            operator.invariant(),
            operator.definition() == sums_sales(dates@, names.values()),
            operator.history() == Seq::<Taken<RecordBatch, PartialSums>>::empty(),
    {
        let failure = match publish_bounds_of_dates(batches.as_slice(), &bounds, dates) {
            Ok(()) => None,
            Err(error) => Some(error),
        };
        let lookup = DateLookup::create(batches.as_slice(), &names, dates);
        SumSales {
            names,
            lookup,
            partial: None,
            is_sent: false,
            failure,
            dates,
            history: Ghost(Seq::empty()),
        }
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            self.history().len() == 0 ==> (self.definition().allows)(self.history(), true),
    {
        if self.history@.len() == 0 {
            assert(items_sent(self.history@) =~= Seq::empty());
            assert(items_taken(self.history@) =~= Seq::empty());
        }
    }
}

impl operator::UnarySpecImpl<RecordBatch, PartialSums> for SumSales {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialSums> {
        sums_sales(self.dates@, self.names.values())
    }

    closed spec fn invariant(&self) -> bool {
        let names = self.names.values();
        let taken = rows_of_items(items_taken(self.history@), rows_to_sum(self.dates@));
        &&& self.names.is_right()
        &&& self.lookup matches Some(lookup) ==> lookup.is_right(self.dates@, names)
        &&& match self.partial {
            Some(partial) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& self.lookup matches Some(lookup) && partial.weeks == lookup.weeks()
                &&& partial.is_right(names)
                &&& partial.sales@ == taken
                &&& items_sent(self.history@) == Seq::<PartialSums>::empty()
            },
            None => {
                &&& self.is_sent == (self.history@.len() > 0)
                &&& self.is_sent ==> (sums_sales(self.dates@, names).allows)(self.history@, true)
            },
        }
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, PartialSums>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<RecordBatch, PartialSums> for SumSales {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<PartialSums>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        let ghost names = self.names.values();
        proof {
            taking_in_goes_on(before.history@, batch);
            assert(taken.push(batch).drop_last() =~= taken);
            if self.history@.len() == 0 {
                assert(taken =~= Seq::empty());
                assert(items_sent(self.history@) =~= Seq::empty());
            }
        }
        let Some(lookup) = self.lookup.take() else {
            return Err(
                create_error(
                    "two dates have the same key, or the keys or the weeks of the dates are too far apart",
                ),
            );
        };
        let mut partial = match self.partial.take() {
            Some(partial) => partial,
            None => {
                proof {
                    lookup.weeks_are_right(self.dates@, names);
                }
                PartialSums::create(lookup.get_weeks(), Ghost(names))
            },
        };
        assert(partial.sales@ == rows_of_items(taken, rows_to_sum(self.dates@)));
        add_facts(&mut partial, &lookup, &batch, self.dates, Ghost(names))?;
        self.lookup = Some(lookup);
        self.partial = Some(partial);
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            assert(partial.sales@ == rows_of_items(taken.push(batch), rows_to_sum(self.dates@)));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<PartialSums>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        let Some(partial) = self.partial.take() else {
            return Ok(true);
        };
        sender.send(partial)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![partial]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![partial]);
            sending_goes_on(before.history@, seq![partial]);
            assert(Seq::<PartialSums>::empty() + seq![partial] =~= seq![partial]);
            rows_of_one_item(partial, rows_summed());
        }
        Ok(true)
    }
}

pub proof fn sum_sales_is_proved()
    ensures
        is_proved::<RecordBatch, PartialSums, SumSales>(),
{
    assert forall|operator: SumSales| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
