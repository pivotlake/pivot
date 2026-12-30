//! The operator that sums up sales: every worker looks up the date and the store of the facts it
//! gets, and adds their prices to the sums of the store's group and the date's day. Facts that
//! follow each other with the same date have it looked up once. When no fact comes any more, the
//! worker sends its sums.

use super::date_lookup::{DayNames, is_class_of};
use super::group_sums::{PartialSums, class_of, one_sale_has_its_price, rows_summed};
use super::prepare::Dimensions;
use super::sales_by_day::{
    fact_types, fact_with_store_and_date_is_one_sale, fact_without_store_is_no_sale,
    facts_without_date_are_no_sales, is_fact_row, is_kept_date, is_kept_store, is_sale_row,
    join_sales, more_facts, no_facts_have_no_sales, no_stores_have_no_sales, sale_of,
};
use super::store_lookup::is_group_of;
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column::{Column, SliceValue};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The sales that the facts of a batch are.
pub open spec fn rows_to_sum(stores: Rows, dates: Rows) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| join_sales(stores, rows_in()(batch), dates)
}

/// Sends sums of the sales that the facts it took in are, with each sale in one of them.
pub open spec fn sums_sales(stores: Rows, dates: Rows, names: Seq<Value>) -> OperatorDefinition<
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
                    rows_to_sum(stores, dates),
                )
            },
    }
}

/// Whether `all` is what the operator that prepares the tables sent: the tables of the kept
/// stores and dates, or nothing if there is no store.
pub open spec fn are_dimensions(
    all: Seq<Dimensions>,
    stores: Rows,
    dates: Rows,
    names: Seq<Value>,
) -> bool {
    if all.len() == 0 {
        stores == Multiset::<Row>::empty()
    } else {
        all.len() == 1 && all[0].is_right(stores, dates, names)
    }
}

/// The price with these digits, which is NULL if there are none.
spec fn price_value(digits: Option<i64>) -> Value {
    match digits {
        Some(digits) => Value::Decimal { digits: digits as int, scale: 2 },
        None => Value::Null,
    }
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

/// Adds the sales that the facts of a batch are. Facts that follow each other with the same date
/// have it looked up once, and are left out at once if no kept date has it.
fn add_facts(
    partial: &mut PartialSums,
    dimensions: &Dimensions,
    batch: &RecordBatch,
    stores: Ghost<Rows>,
    dates: Ghost<Rows>,
    names: Ghost<Seq<Value>>,
) -> (result: Result<(), UnaryError>)
    requires
        old(partial).is_right(names@),
        old(partial).keys() == dimensions.stores.keys(),
        dimensions.is_right(stores@, dates@, names@),
        batch.column_types() == fact_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_fact_row(#[trigger] batch.rows()[i]),
    ensures
        result is Ok ==> {
            &&& final(partial).is_right(names@)
            &&& final(partial).groups == old(partial).groups
            &&& final(partial).sales@ == old(partial).sales@.add(
                join_sales(stores@, batch.rows().to_multiset(), dates@),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost before = partial.sales@;
    let ghost keys = partial.keys();
    let ghost groups = partial.groups;
    let ghost price_type = fact_types()[2];
    let with_digits = batch.reinterpret_column(2, Type::Int64)?;
    let date_column = batch.read_column::<i32>(0);
    let store_column = batch.read_column::<i32>(1);
    let digit_column = with_digits.read_column::<i64>(2);
    let (date_values, store_values, digit_values) = (
        date_column.as_slice(),
        store_column.as_slice(),
        digit_column.as_slice(),
    );
    let (dates_have_nulls, stores_have_nulls, prices_have_nulls) = (
        date_column.has_nulls(),
        store_column.has_nulls(),
        digit_column.has_nulls(),
    );
    let row_count = batch.count_rows();
    proof {
        dimensions.dates.dates_are_kept_dates(dates@, names@);
        dimensions.stores.groups_are_right(stores@);
        no_facts_have_no_sales(stores@, dates@);
        assert(rows.take(0) =~= Seq::<Row>::empty());
        assert(rows.take(0).to_multiset() =~= Multiset::<Row>::empty());
        assert(before.add(join_sales(stores@, rows.take(0).to_multiset(), dates@)) =~= before);
        assert forall|j: int| 0 <= j < rows.len() implies (#[trigger] rows[j])[2] == price_value(
            digit_column@[j],
        ) by {
            assert(is_fact_row(rows[j]));
            let changed = with_digits.rows()[j];
            assert(changed == rows[j].update(2, reinterpret(rows[j][2], price_type, Type::Int64)));
            assert(changed[2] == value_or_null(digit_column@[j]));
        }
    }
    let mut row: u32 = 0;
    while row < row_count
        invariant
            row <= row_count,
            row_count == rows.len(),
            date_column@.len() == rows.len(),
            store_column@.len() == rows.len(),
            digit_column@.len() == rows.len(),
            date_values.len() == rows.len(),
            store_values.len() == rows.len(),
            digit_values.len() == rows.len(),
            forall|r: int|
                0 <= r < rows.len() && date_column@[r] is Some ==> #[trigger] date_values[r]
                    == date_column@[r]->Some_0,
            forall|r: int|
                0 <= r < rows.len() && store_column@[r] is Some ==> #[trigger] store_values[r]
                    == store_column@[r]->Some_0,
            forall|r: int|
                0 <= r < rows.len() && digit_column@[r] is Some ==> #[trigger] digit_values[r]
                    == digit_column@[r]->Some_0,
            !dates_have_nulls ==> forall|r: int|
                0 <= r < rows.len() ==> #[trigger] date_column@[r] is Some,
            !stores_have_nulls ==> forall|r: int|
                0 <= r < rows.len() ==> #[trigger] store_column@[r] is Some,
            !prices_have_nulls ==> forall|r: int|
                0 <= r < rows.len() ==> #[trigger] digit_column@[r] is Some,
            forall|j: int|
                0 <= j < rows.len() ==> {
                    &&& is_fact_row(#[trigger] rows[j])
                    &&& rows[j][0] == value_or_null(date_column@[j])
                    &&& rows[j][1] == value_or_null(store_column@[j])
                    &&& rows[j][2] == price_value(digit_column@[j])
                },
            forall|date: Row| #[trigger] dates@.count(date) > 0 ==> is_kept_date(date),
            forall|store: Row| #[trigger] stores@.count(store) > 0 ==> is_kept_store(store),
            dimensions.is_right(stores@, dates@, names@),
            dimensions.stores.keys() == keys,
            partial.is_right(names@),
            partial.keys() == keys,
            partial.groups == groups,
            partial.sales@ == before.add(
                join_sales(stores@, rows.take(row as int).to_multiset(), dates@),
            ),
        decreases row_count - row,
    {
        let Some(date) = read_value(&date_column, date_values, dates_have_nulls, row) else {
            proof {
                let fact = rows[row as int];
                let one = Multiset::singleton(fact);
                assert(rows.take(row + 1) =~= rows.take(row as int).push(fact));
                assert(rows.take(row + 1).to_multiset() =~= rows.take(row as int).to_multiset().add(
                    one,
                ));
                more_facts(stores@, rows.take(row as int).to_multiset(), one, dates@);
                assert forall|other: Row, date: Row|
                    #![trigger one.count(other), dates@.count(date)]
                    one.count(other) > 0 && dates@.count(date) > 0 implies other[0] == Value::Null
                    || date[0] != other[0] by {
                    assert(other == fact);
                }
                facts_without_date_are_no_sales(one, stores@, dates@);
                assert(partial.sales@ =~= before.add(
                    join_sales(stores@, rows.take(row + 1).to_multiset(), dates@),
                ));
            }
            row += 1;
            continue;
        };
        let end = find_end_of_run(&date_column, date_values, dates_have_nulls, row, date);
        let (found, date_row) = dimensions.dates.find(date, dates, names);
        let Some(class) = found else {
            proof {
                let facts = rows.subrange(row as int, end as int);
                assert(rows.take(end as int) =~= rows.take(row as int) + facts);
                vstd::seq_lib::lemma_multiset_commutative(rows.take(row as int), facts);
                more_facts(stores@, rows.take(row as int).to_multiset(), facts.to_multiset(), dates@);
                assert forall|fact: Row| #[trigger] facts.to_multiset().count(fact) > 0 implies is_fact_row(
                    fact,
                ) && fact[0] == Value::Integer(date as int) by {
                    assert(facts.contains(fact));
                    let i = facts.index_of(fact);
                    assert(facts[i] == rows[row + i]);
                    assert(date_column@[row + i] == Some(date));
                }
                facts_without_date_are_no_sales(facts.to_multiset(), stores@, dates@);
                assert(partial.sales@ =~= before.add(
                    join_sales(stores@, rows.take(end as int).to_multiset(), dates@),
                ));
            }
            row = end;
            continue;
        };
        let ghost run_start = row;
        while row < end
            invariant
                run_start <= row <= end <= row_count,
                row_count == rows.len(),
                date_column@.len() == rows.len(),
                store_column@.len() == rows.len(),
                digit_column@.len() == rows.len(),
                store_values.len() == rows.len(),
                digit_values.len() == rows.len(),
                forall|r: int|
                    0 <= r < rows.len() && store_column@[r] is Some ==> #[trigger] store_values[r]
                        == store_column@[r]->Some_0,
                forall|r: int|
                    0 <= r < rows.len() && digit_column@[r] is Some ==> #[trigger] digit_values[r]
                        == digit_column@[r]->Some_0,
                !stores_have_nulls ==> forall|r: int|
                    0 <= r < rows.len() ==> #[trigger] store_column@[r] is Some,
                !prices_have_nulls ==> forall|r: int|
                    0 <= r < rows.len() ==> #[trigger] digit_column@[r] is Some,
                forall|j: int|
                    0 <= j < rows.len() ==> {
                        &&& is_fact_row(#[trigger] rows[j])
                        &&& rows[j][0] == value_or_null(date_column@[j])
                        &&& rows[j][1] == value_or_null(store_column@[j])
                        &&& rows[j][2] == price_value(digit_column@[j])
                    },
                forall|r: int| run_start <= r < end ==> #[trigger] date_column@[r] == Some(date),
                forall|date: Row| #[trigger] dates@.count(date) > 0 ==> is_kept_date(date),
                forall|store: Row| #[trigger] stores@.count(store) > 0 ==> is_kept_store(store),
                class <= 7,
                is_class_of(class, date_row@, date as int, dates@, names@),
                forall|other: Row| #[trigger]
                    dates@.count(other) > 0 && other[0] == Value::Integer(date as int) ==> other
                        == date_row@,
                dimensions.is_right(stores@, dates@, names@),
                dimensions.stores.keys() == keys,
                partial.is_right(names@),
                partial.keys() == keys,
                partial.groups == groups,
                partial.sales@ == before.add(
                    join_sales(stores@, rows.take(row as int).to_multiset(), dates@),
                ),
            decreases end - row,
        {
            let ghost fact = rows[row as int];
            let ghost one = Multiset::singleton(fact);
            let ghost sales_earlier = partial.sales@;
            proof {
                assert(rows.take(row + 1) =~= rows.take(row as int).push(fact));
                assert(rows.take(row + 1).to_multiset() =~= rows.take(row as int).to_multiset().add(
                    one,
                ));
                more_facts(stores@, rows.take(row as int).to_multiset(), one, dates@);
                assert(date_column@[row as int] == Some(date));
                assert(fact[0] == Value::Integer(date as int));
            }
            let found = match read_value(&store_column, store_values, stores_have_nulls, row) {
                Some(store) => dimensions.stores.find(store, stores),
                None => (None, Ghost(Seq::<Value>::empty())),
            };
            match found.0 {
                Some(group) => {
                    let ghost store_row = found.1@;
                    let ghost sale = sale_of(store_row, fact, date_row@);
                    let digits = read_value(&digit_column, digit_values, prices_have_nulls, row);
                    let (slot, total) = match digits {
                        Some(digits) => (class, digits),
                        None => (7, 0),
                    };
                    proof {
                        assert(is_group_of(group, store_row, fact[1]->Integer_0, stores@, keys));
                        assert(stores@.count(store_row) > 0);
                        assert(dates@.count(date_row@) > 0);
                        fact_with_store_and_date_is_one_sale(
                            fact,
                            store_row,
                            date_row@,
                            stores@,
                            dates@,
                        );
                        assert(is_sale_row(sale));
                        one_sale_has_its_price(sale);
                        assert(class_of(names@, sale) == slot);
                        assert forall|other: Row| #[trigger]
                            Multiset::singleton(sale).count(other) > 0 implies other == sale by {}
                    }
                    partial.add_sales(
                        group as usize,
                        slot,
                        1,
                        total,
                        Ghost(Multiset::singleton(sale)),
                        names,
                    )?;
                },
                None => {
                    proof {
                        fact_without_store_is_no_sale(fact, stores@, dates@);
                    }
                },
            }
            proof {
                assert(partial.sales@ =~= before.add(
                    join_sales(stores@, rows.take(row + 1).to_multiset(), dates@),
                ));
            }
            row += 1;
        }
    }
    assert(rows.take(rows.len() as int) =~= rows);
    Ok(())
}

pub struct SumSales {
    names: DayNames,
    /// What the operator that prepares the tables sent.
    dimensions: AllSent<Dimensions>,
    /// `None` until the first batch, and after the sums were sent.
    partial: Option<PartialSums>,
    is_sent: bool,
    stores: Ghost<Rows>,
    dates: Ghost<Rows>,
    history: Ghost<Seq<Taken<RecordBatch, PartialSums>>>,
}

impl SumSales {
    /// The operator for the tables of the kept `stores` and `dates`.
    pub fn create(
        dimensions: AllSent<Dimensions>,
        names: DayNames,
        stores: Ghost<Rows>,
        dates: Ghost<Rows>,
    ) -> (operator: Self)
        requires
            names.is_right(),
            are_dimensions(dimensions@, stores@, dates@, names.values()),
        ensures
            operator.invariant(),
            operator.definition() == sums_sales(stores@, dates@, names.values()),
            operator.history() == Seq::<Taken<RecordBatch, PartialSums>>::empty(),
    {
        let operator = SumSales {
            names,
            dimensions,
            partial: None,
            is_sent: false,
            stores,
            dates,
            history: Ghost(Seq::empty()),
        };
        assert(items_sent(operator.history@) =~= Seq::empty());
        assert(items_taken(operator.history@) =~= Seq::empty());
        operator
    }

    /// The sales that the facts it took in are.
    spec fn taken_sales(&self) -> Rows {
        rows_of_items(items_taken(self.history@), rows_to_sum(self.stores@, self.dates@))
    }
}

impl operator::UnarySpecImpl<RecordBatch, PartialSums> for SumSales {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialSums> {
        sums_sales(self.stores@, self.dates@, self.names.values())
    }

    closed spec fn invariant(&self) -> bool {
        let names = self.names.values();
        &&& self.names.is_right()
        &&& are_dimensions(self.dimensions@, self.stores@, self.dates@, names)
        &&& match self.partial {
            Some(partial) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& self.dimensions@.len() == 1
                &&& partial.is_right(names)
                &&& partial.keys() == self.dimensions@[0].stores.keys()
                &&& partial.sales@ == self.taken_sales()
                &&& items_sent(self.history@) == Seq::<PartialSums>::empty()
            },
            None => if self.is_sent {
                (sums_sales(self.stores@, self.dates@, names).allows)(self.history@, true)
            } else {
                &&& items_sent(self.history@) == Seq::<PartialSums>::empty()
                &&& self.taken_sales() == Multiset::<Row>::empty()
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
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        let ghost names = self.names.values();
        let ghost to_sum = rows_to_sum(self.stores@, self.dates@);
        proof {
            taking_in_goes_on(before.history@, batch);
            assert(taken.push(batch).drop_last() =~= taken);
            assert(rows_of_items(taken.push(batch), to_sum) == rows_of_items(taken, to_sum).add(
                to_sum(batch),
            ));
        }
        let dimensions = self.dimensions.as_slice();
        if dimensions.len() > 0 {
            let dimensions = &dimensions[0];
            let mut partial = match self.partial.take() {
                Some(partial) => partial,
                None => {
                    proof {
                        dimensions.stores.groups_are_right(self.stores@);
                    }
                    PartialSums::create(dimensions.stores.share_groups(), Ghost(names))
                },
            };
            assert(partial.sales@ =~= rows_of_items(taken, to_sum));
            add_facts(&mut partial, dimensions, &batch, self.stores, self.dates, Ghost(names))?;
            self.partial = Some(partial);
        } else {
            proof {
                no_stores_have_no_sales(rows_in()(batch), self.dates@);
                assert(rows_of_items(taken.push(batch), to_sum) =~= Multiset::<Row>::empty());
            }
        }
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<PartialSums>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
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
}

} // verus!
