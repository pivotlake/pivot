//! The operator that prepares what every worker needs to find the store and the day of a sale:
//! one worker takes in the stores, and when no store comes any more, it creates the table of
//! the dates of the year and the table of the stores with the offset. Before it sends them, it
//! publishes two bounds that the keys of the dates of the year are within, so that a scan of the
//! sales can leave out row groups without a sale in the year.

use super::date_lookup::{DateLookup, DayNames, are_date_batches};
use super::sales_by_day::{dates_of_year, is_store_row, store_types, stores_with_offset};
use super::store_lookup::{StoreLookup, are_store_batches};
use arrow_array::RecordBatch;
use dispatch::{BoundarySlot, OperatorIO, Sender, Unary, UnaryError, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::{find_item_with_row, rows_of_items};
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::slots::{ValueSlot, can_be_published};
use sql_semantics::sql::expression::{CompareType, compare};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The tables that find the day of a date of the year and the group of a store with the offset.
pub struct Dimensions {
    pub dates: DateLookup,
    pub stores: StoreLookup,
}

impl Dimensions {
    /// Whether these are the tables of the kept `stores` and the kept `dates`.
    pub open spec fn is_right(&self, stores: Rows, dates: Rows, names: Seq<Value>) -> bool {
        &&& self.dates.is_right(dates, names)
        &&& self.stores.is_right(stores)
    }
}

/// Whether `value` is a whole number that compares as `compare_type` with the key of each of
/// `dates`.
pub open spec fn bounds_keys(dates: Rows, compare_type: CompareType) -> spec_fn(Value) -> bool {
    |value: Value|
        value is Integer && forall|date: Row| #[trigger]
            dates.count(date) > 0 && date[0] != Value::Null ==> compare(
                value,
                compare_type,
                date[0],
            ) == Value::Boolean(true)
}

/// Takes in the stores, and sends the tables of those with `offset` and of `dates` once, unless
/// no batch of stores came.
pub open spec fn prepares_dimensions(offset: Value, dates: Rows, names: Seq<Value>) -> OperatorDefinition<
    RecordBatch,
    Dimensions,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == store_types()
                &&& forall|i: int|
                    0 <= i < item.rows().len() ==> is_store_row(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, Dimensions>>, is_finished: bool|
            {
                let sent = items_sent(history);
                let stores = rows_of_items(items_taken(history), rows_in());
                is_finished ==> {
                    ||| history.len() == 0
                    ||| sent.len() == 1 && sent[0].is_right(
                        stores_with_offset(stores, offset),
                        dates,
                        names,
                    )
                }
            },
    }
}

/// Publishes a bound of the keys of the dates.
fn publish_bound(allocator: &mut SlabAllocator, slot: &BoundarySlot, bound: i32) -> (result:
    Result<(), UnaryError>)
    requires
        slot.value_type() == Type::Int32,
        slot.allows(Value::Integer(bound as int)),
{
    let mut column = ColumnBuilder::<i32>::new(allocator, 1);
    column.push(allocator, Some(bound))?;
    let array = column.finish();
    assert(array.values() =~= seq![Value::Integer(bound as int)]);
    assert(can_be_published(*slot, array));
    slot.publish_value(array);
    Ok(())
}

pub struct PrepareDimensions {
    allocator: SlabAllocator,
    /// Everything that the scan of the dates sent.
    date_batches: AllSent<RecordBatch>,
    names: DayNames,
    offset: Option<i32>,
    year: Option<i32>,
    /// Gets a key that no date of the year has a smaller one than.
    lower_slot: Arc<BoundarySlot>,
    /// Gets a key that no date of the year has a larger one than.
    upper_slot: Arc<BoundarySlot>,
    store_batches: Vec<RecordBatch>,
    is_sent: bool,
    all_dates: Ghost<Rows>,
    history: Ghost<Seq<Taken<RecordBatch, Dimensions>>>,
}

/// Whether the slots can get bounds of the keys of `dates`.
pub open spec fn take_bounds(lower_slot: BoundarySlot, upper_slot: BoundarySlot, dates: Rows) -> bool {
    &&& lower_slot.value_type() == Type::Int32
    &&& upper_slot.value_type() == Type::Int32
    &&& forall|value: Value|
        bounds_keys(dates, CompareType::LessEqual)(value) ==> #[trigger] lower_slot.allows(value)
    &&& forall|value: Value|
        bounds_keys(dates, CompareType::GreaterEqual)(value) ==> #[trigger] upper_slot.allows(
            value,
        )
}

impl PrepareDimensions {
    /// The operator for the dates in `date_batches`, which is everything that the scan of the
    /// dates sent.
    pub fn create(
        date_batches: AllSent<RecordBatch>,
        names: DayNames,
        offset: Option<i32>,
        year: Option<i32>,
        lower_slot: Arc<BoundarySlot>,
        upper_slot: Arc<BoundarySlot>,
        all_dates: Ghost<Rows>,
    ) -> (operator: Self)
        requires
            are_date_batches(date_batches@, all_dates@),
            names.is_right(),
            take_bounds(*lower_slot, *upper_slot, dates_of_year(all_dates@, value_or_null(year))),
        ensures
            operator.invariant(),
            operator.definition() == prepares_dimensions(
                value_or_null(offset),
                dates_of_year(all_dates@, value_or_null(year)),
                names.values(),
            ),
            operator.history() == Seq::<Taken<RecordBatch, Dimensions>>::empty(),
    {
        let operator = PrepareDimensions {
            allocator: SlabAllocator::new(false),
            date_batches,
            names,
            offset,
            year,
            lower_slot,
            upper_slot,
            store_batches: Vec::new(),
            is_sent: false,
            all_dates,
            history: Ghost(Seq::empty()),
        };
        assert(items_taken(operator.history@) =~= Seq::empty());
        assert(items_sent(operator.history@) =~= Seq::empty());
        operator
    }

    /// The dates of the year, with their key and the name of their day.
    spec fn kept_dates(&self) -> Rows {
        dates_of_year(self.all_dates@, value_or_null(self.year))
    }
}

impl operator::UnarySpecImpl<RecordBatch, Dimensions> for PrepareDimensions {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, Dimensions> {
        prepares_dimensions(value_or_null(self.offset), self.kept_dates(), self.names.values())
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.names.is_right()
        &&& are_date_batches(self.date_batches@, self.all_dates@)
        &&& take_bounds(*self.lower_slot, *self.upper_slot, self.kept_dates())
        &&& self.store_batches@ == items_taken(self.history@)
        &&& forall|b: int|
            0 <= b < self.store_batches.len() ==> {
                let batch = #[trigger] self.store_batches[b];
                &&& batch.column_types() == store_types()
                &&& forall|i: int|
                    0 <= i < batch.rows().len() ==> is_store_row(#[trigger] batch.rows()[i])
            }
        &&& if self.is_sent {
            (prepares_dimensions(
                value_or_null(self.offset),
                self.kept_dates(),
                self.names.values(),
            ).allows)(self.history@, true)
        } else {
            items_sent(self.history@) == Seq::<Dimensions>::empty()
        }
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, Dimensions>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<RecordBatch, Dimensions> for PrepareDimensions {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<Dimensions>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        proof {
            taking_in_goes_on(before.history@, batch);
        }
        self.store_batches.push(batch);
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
            assert forall|b: int| 0 <= b < self.store_batches.len() implies {
                let batch = #[trigger] self.store_batches[b];
                &&& batch.column_types() == store_types()
                &&& forall|i: int|
                    0 <= i < batch.rows().len() ==> is_store_row(#[trigger] batch.rows()[i])
            } by {
                if b < before.store_batches.len() {
                    assert(self.store_batches[b] == before.store_batches[b]);
                }
            }
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<Dimensions>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost names = self.names.values();
        let ghost kept_dates = self.kept_dates();
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent || self.store_batches.len() == 0 {
            return Ok(true);
        }
        let Some(dates) = DateLookup::create(
            self.date_batches.as_slice(),
            &self.names,
            self.year,
            self.all_dates,
        ) else {
            return Err(
                create_error(
                    "two dates of the year have the same key, or their keys are too far apart",
                ),
            );
        };
        let (lower, upper) = dates.find_bounds(Ghost(kept_dates), Ghost(names));
        proof {
            dates.dates_are_kept_dates(kept_dates, names);
            assert(bounds_keys(kept_dates, CompareType::LessEqual)(Value::Integer(lower as int)));
            assert(bounds_keys(kept_dates, CompareType::GreaterEqual)(Value::Integer(upper as int)));
        }
        publish_bound(&mut self.allocator, &self.lower_slot, lower)?;
        publish_bound(&mut self.allocator, &self.upper_slot, upper)?;
        let ghost batches = self.store_batches@;
        let ghost all_stores = rows_of_items(batches, rows_in());
        proof {
            assert forall|row: Row| #[trigger] all_stores.count(row) > 0 implies is_store_row(row) by {
                let b = find_item_with_row(batches, rows_in(), row);
                let batch = self.store_batches[b];
                assert(batch.rows().to_multiset().count(row) > 0);
                assert(batch.rows().contains(row));
                assert(batch.rows()[batch.rows().index_of(row)] == row);
            }
            assert(are_store_batches(batches, all_stores));
        }
        let stores = StoreLookup::create(
            self.store_batches.as_slice(),
            self.offset,
            Ghost(all_stores),
        )?;
        let dimensions = Dimensions { dates, stores };
        sender.send(dimensions)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![dimensions]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![dimensions]);
            sending_goes_on(before.history@, seq![dimensions]);
            assert(Seq::<Dimensions>::empty() + seq![dimensions] =~= seq![dimensions]);
        }
        Ok(true)
    }
}

pub proof fn prepare_dimensions_is_proved()
    ensures
        is_proved::<RecordBatch, Dimensions, PrepareDimensions>(),
{
}

} // verus!
