//! The two operators that sum up durations: every worker has a summary for each bucket and
//! adds the rows it gets, and then one worker merges the summaries of all workers.

#[cfg(verus_only)]
use super::super::partial_results::passing_rows_in;
use super::buckets::{Buckets, Panel};
#[cfg(verus_only)]
use crate::facts::aggregated_values::{
    extreme_is_found, extreme_of_both, extreme_without_values, has_only_integers, sum_adds_a_row,
    sums_add_up,
};
#[cfg(verus_only)]
use crate::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
#[cfg(verus_only)]
use crate::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys, no_rows_have_no_groups,
};
#[cfg(verus_only)]
use crate::facts::row_bags::{rows_of_items, rows_of_one_item};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, is_null_or, value_or_null};
use crate::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, all_rows, continue_history, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use crate::pipeline::operator::{Taken, create_error};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::{chain, channels, operator};
#[cfg(verus_only)]
use crate::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key,
    has_values, is_extreme, select_group, sum,
};
#[cfg(verus_only)]
use crate::sql::expression::{CompareType, Expression, evaluate};
#[cfg(verus_only)]
use crate::sql::value::Value;
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    WorkerIdOutput,
};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the row has a time and a duration, either of which can be NULL.
pub open spec fn is_request_row(row: Row) -> bool {
    &&& row.len() == 2
    &&& is_null_or::<Microseconds>(row, 0)
    &&& is_null_or::<i32>(row, 1)
}

/// The types of the time and the duration.
pub open spec fn request_row_types() -> Seq<Type> {
    seq![Type::Timestamp, Type::Int32]
}

pub open spec fn are_request_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_request_row(row)
}

pub open spec fn duration() -> Expression {
    Expression::Column(1)
}

pub open spec fn summary_functions() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::Sum(duration()),
        AggregateFunction::Min(duration()),
        AggregateFunction::Max(duration()),
    ]
}

#[derive(Clone, Copy)]
pub struct Durations {
    pub sum: i128,
    pub min: i32,
    pub max: i32,
}

/// What is known about the rows of one bucket.
#[derive(Clone, Copy)]
pub struct Summary {
    pub has_rows: bool,
    /// `None` if no row has a duration.
    pub durations: Option<Durations>,
}

impl Summary {
    pub open spec fn is_right(&self, rows: Rows) -> bool {
        &&& self.has_rows == (rows.len() > 0)
        &&& match self.durations {
            Some(durations) => {
                &&& has_values(duration(), rows)
                &&& durations.sum == sum(duration(), rows)
                &&& is_extreme(
                    Value::Integer(durations.min as int),
                    duration(),
                    CompareType::LessEqual,
                    rows,
                )
                &&& is_extreme(
                    Value::Integer(durations.max as int),
                    duration(),
                    CompareType::GreaterEqual,
                    rows,
                )
            },
            None => !has_values(duration(), rows) && sum(duration(), rows) == 0,
        }
    }

    fn create_for_none() -> (summary: Self)
        ensures
            summary.is_right(Multiset::empty()),
    {
        Summary { has_rows: false, durations: None }
    }

    fn create_for_row(duration: Option<i32>, row: Ghost<Row>) -> (summary: Self)
        requires
            is_request_row(row@),
            row@[1] == match duration {
                Some(duration) => duration.sql_value(),
                None => Value::Null,
            },
        ensures
            summary.is_right(Multiset::singleton(row@)),
    {
        proof {
            let rows = Multiset::singleton(row@);
            sum_adds_a_row(Expression::Column(1), Multiset::empty(), row@);
            assert(Multiset::empty().insert(row@) =~= rows);
            assert(rows.count(row@) > 0);
            assert(rows.len() == 1);
        }
        match duration {
            Some(duration) => {
                let durations = Durations { sum: duration as i128, min: duration, max: duration };
                Summary { has_rows: true, durations: Some(durations) }
            },
            None => Summary { has_rows: true, durations: None },
        }
    }

    /// The summary of the rows of both.
    fn merge(self, other: Self, rows: Ghost<Rows>, other_rows: Ghost<Rows>) -> (merged: Result<
        Self,
        UnaryError,
    >)
        requires
            self.is_right(rows@),
            other.is_right(other_rows@),
            are_request_rows(rows@),
            are_request_rows(other_rows@),
        ensures
            merged matches Ok(merged) ==> merged.is_right(rows@.add(other_rows@)),
    {
        let ghost both = rows@.add(other_rows@);
        proof {
            sums_add_up(duration(), rows@, other_rows@);
            assert(rows@.add(other_rows@) =~= other_rows@.add(rows@));
            assert(has_values(duration(), both) == (has_values(duration(), rows@) || has_values(
                duration(),
                other_rows@,
            ))) by {
                if has_values(duration(), rows@) {
                    let row = choose|row: Row| #[trigger]
                        rows@.count(row) > 0 && evaluate(duration(), row) != Value::Null;
                    assert(both.count(row) > 0);
                }
                if has_values(duration(), other_rows@) {
                    let row = choose|row: Row| #[trigger]
                        other_rows@.count(row) > 0 && evaluate(duration(), row) != Value::Null;
                    assert(both.count(row) > 0);
                }
            }
        }
        let durations = match (self.durations, other.durations) {
            (Some(one), Some(two)) => {
                let Some(sum) = one.sum.checked_add(two.sum) else {
                    return Err(create_error("a sum does not fit into 128 bits"));
                };
                proof {
                    let groups = (rows@, other_rows@);
                    let (mins, maxs) = (
                        (one.min as int, two.min as int),
                        (one.max as int, two.max as int),
                    );
                    extreme_of_both(mins, duration(), CompareType::LessEqual, groups);
                    extreme_of_both(maxs, duration(), CompareType::GreaterEqual, groups);
                }
                let min = if one.min <= two.min {
                    one.min
                } else {
                    two.min
                };
                let max = if one.max >= two.max {
                    one.max
                } else {
                    two.max
                };
                Some(Durations { sum, min, max })
            },
            (Some(one), None) => {
                proof {
                    one.stay_right(rows@, other_rows@);
                }
                Some(one)
            },
            (None, Some(two)) => {
                proof {
                    two.stay_right(other_rows@, rows@);
                }
                Some(two)
            },
            (None, None) => None,
        };
        Ok(Summary { has_rows: self.has_rows || other.has_rows, durations })
    }
}

impl Durations {
    proof fn stay_right(self, rows: Rows, others: Rows)
        requires
            (Summary { has_rows: rows.len() > 0, durations: Some(self) }).is_right(rows),
            !has_values(duration(), others),
        ensures
            is_extreme(
                Value::Integer(self.min as int),
                duration(),
                CompareType::LessEqual,
                rows.add(others),
            ),
            is_extreme(
                Value::Integer(self.max as int),
                duration(),
                CompareType::GreaterEqual,
                rows.add(others),
            ),
    {
        extreme_without_values(
            Value::Integer(self.min as int),
            duration(),
            CompareType::LessEqual,
            rows,
            others,
        );
        extreme_without_values(
            Value::Integer(self.max as int),
            duration(),
            CompareType::GreaterEqual,
            rows,
            others,
        );
    }
}

impl Panel {
    /// The rows of bucket `i`.
    pub open spec fn rows_of(&self, rows: Rows, i: int) -> Rows {
        select_group(rows, self.by_bucket(), self.key_of(i))
    }

    pub open spec fn is_in_a_bucket(&self, row: Row) -> bool {
        exists|i: int|
            0 <= i < self.bucket_count() && evaluate_group_key(self.by_bucket(), row)
                == #[trigger] self.key_of(i)
    }

    /// Whether there is a summary for every bucket, and they are of `rows`.
    pub open spec fn are_summaries_of(&self, summaries: Seq<Summary>, rows: Rows) -> bool {
        &&& summaries.len() == self.bucket_count()
        &&& forall|i: int|
            0 <= i < summaries.len() ==> (#[trigger] summaries[i]).is_right(self.rows_of(rows, i))
        &&& forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> is_request_row(row) && self.is_in_a_bucket(row)
    }

    proof fn rows_of_both(&self, first: Rows, second: Rows, i: int)
        ensures
            self.rows_of(first.add(second), i) == self.rows_of(first, i).add(
                self.rows_of(second, i),
            ),
    {
        assert(self.rows_of(first.add(second), i) =~= self.rows_of(first, i).add(
            self.rows_of(second, i),
        ));
    }
}

/// The summaries of the rows that one worker took in. The first worker merges them.
pub struct PartialSummaries {
    /// By bucket.
    pub summaries: Vec<Summary>,
    pub rows: Ghost<Rows>,
}

impl PartialSummaries {
    pub open spec fn is_right(&self, panel: Panel) -> bool {
        panel.are_summaries_of(self.summaries@, self.rows@)
    }

    fn create(buckets: &Buckets) -> (created: Self)
        requires
            buckets.is_right(),
        ensures
            created.is_right(buckets.panel()),
            created.rows@ == Multiset::<Row>::empty(),
    {
        let ghost panel = buckets.panel();
        let ghost none = Multiset::<Row>::empty();
        let count = buckets.count();
        let mut summaries: Vec<Summary> = Vec::with_capacity(count);
        for i in 0..count
            invariant
                summaries.len() == i,
                none == Multiset::<Row>::empty(),
                forall|j: int| 0 <= j < i ==> (#[trigger] summaries[j]).is_right(none),
        {
            let ghost earlier = summaries@;
            summaries.push(Summary::create_for_none());
            assert forall|j: int| 0 <= j < i + 1 implies (#[trigger] summaries[j]).is_right(none) by {
                if j < i {
                    assert(summaries[j] == earlier[j]);
                }
            }
        }
        assert forall|i: int| 0 <= i < summaries.len() implies (#[trigger] summaries[i]).is_right(
            panel.rows_of(none, i),
        ) by {
            assert(panel.rows_of(none, i) =~= none);
        }
        PartialSummaries { summaries, rows: Ghost(none) }
    }

    fn add_row(&mut self, buckets: &Buckets, time: Microseconds, duration: Option<i32>, row: Ghost<
        Row,
    >) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(buckets.panel()),
            buckets.is_right(),
            is_request_row(row@),
            buckets.panel().range.start.0 <= time.0 < buckets.panel().range.end.0,
            row@[0] == time.sql_value(),
            row@[1] == match duration {
                Some(duration) => duration.sql_value(),
                None => Value::Null,
            },
        ensures
            result is Ok ==> {
                &&& final(self).is_right(buckets.panel())
                &&& final(self).rows@ == old(self).rows@.insert(row@)
            },
    {
        let ghost panel = buckets.panel();
        let ghost rows = self.rows@;
        let ghost before = self.summaries@;
        let ghost more = Multiset::singleton(row@);
        let bucket = buckets.find(time, row);
        let summary = Summary::create_for_row(duration, row);
        let ghost rows_before = panel.rows_of(rows, bucket as int);
        self.summaries[bucket] = self.summaries[bucket].merge(
            summary,
            Ghost(rows_before),
            Ghost(more),
        )?;
        self.rows = Ghost(rows.insert(row@));
        proof {
            assert(rows.insert(row@) =~= rows.add(more));
            assert forall|i: int| 0 <= i < self.summaries.len() implies (
            #[trigger] self.summaries[i]).is_right(panel.rows_of(self.rows@, i)) by {
                panel.rows_of_both(rows, more, i);
                if i == bucket {
                    assert(panel.rows_of(more, i) =~= more);
                } else {
                    assert(self.summaries[i] == before[i]);
                    if panel.key_of(i) == panel.key_of(bucket as int) {
                        panel.buckets_have_their_own_keys(i, bucket as int);
                    }
                    assert(panel.rows_of(more, i) =~= Multiset::empty());
                    assert(panel.rows_of(rows, i).add(Multiset::empty()) =~= panel.rows_of(
                        rows,
                        i,
                    ));
                }
            }
            assert(panel.is_in_a_bucket(row@));
        }
        Ok(())
    }

    fn merge(&mut self, other: &Self, panel: Ghost<Panel>) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(panel@),
            other.is_right(panel@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(panel@)
                &&& final(self).rows@ == old(self).rows@.add(other.rows@)
            },
    {
        let ghost rows = self.rows@;
        let ghost before = self.summaries@;
        let ghost all = rows.add(other.rows@);
        let count = self.summaries.len();
        for i in 0..count
            invariant
                count == before.len(),
                self.summaries.len() == before.len(),
                before.len() == other.summaries.len(),
                self.rows@ == rows,
                all == rows.add(other.rows@),
                other.is_right(panel@),
                panel@.are_summaries_of(before, rows),
                forall|j: int|
                    0 <= j < i ==> (#[trigger] self.summaries[j]).is_right(panel@.rows_of(all, j)),
                forall|j: int| i <= j < before.len() ==> #[trigger] self.summaries[j] == before[j],
        {
            assert(self.summaries[i as int] == before[i as int]);
            self.summaries[i] = self.summaries[i].merge(
                other.summaries[i],
                Ghost(panel@.rows_of(rows, i as int)),
                Ghost(panel@.rows_of(other.rows@, i as int)),
            )?;
            proof {
                panel@.rows_of_both(rows, other.rows@, i as int);
            }
        }
        self.rows = Ghost(all);
        assert forall|row: Row| #[trigger] all.count(row) > 0 implies is_request_row(row)
            && panel@.is_in_a_bucket(row) by {
            assert(rows.count(row) > 0 || other.rows@.count(row) > 0);
        }
        Ok(())
    }
}

#[cfg(verus_only)]
impl channels::WorkerIdOutputSpecImpl for PartialSummaries {
    open spec fn worker(&self) -> int {
        0
    }
}

impl WorkerIdOutput for PartialSummaries {
    fn worker_id(&self) -> usize {
        0
    }
}

pub open spec fn rows_summed() -> spec_fn(PartialSummaries) -> Rows {
    |partial: PartialSummaries| partial.rows@
}

pub open spec fn rows_to_sum(panel: Panel) -> spec_fn(RecordBatch) -> Rows {
    passing_rows_in(|row: Row| panel.range.contains_row(row))
}

/// Sends summaries of the rows it took in, with each row in one of them.
pub open spec fn sums_durations(panel: Panel) -> OperatorDefinition<RecordBatch, PartialSummaries> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == request_row_types()
                &&& forall|i: int|
                    0 <= i < item.rows().len() ==> is_request_row(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, PartialSummaries>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(panel)
                &&& is_finished ==> rows_of_items(sent, rows_summed()) == rows_of_items(
                    items_taken(history),
                    rows_to_sum(panel),
                )
            },
    }
}

pub struct SumDurations {
    panel: Panel,
    /// `None` until the first batch, and after the summaries were sent.
    summaries: Option<(Buckets, PartialSummaries)>,
    is_sent: bool,
    history: Ghost<Seq<Taken<RecordBatch, PartialSummaries>>>,
}

fn create_buckets(panel: Panel) -> (buckets: Result<Buckets, UnaryError>)
    requires
        panel.width > 0,
    ensures
        buckets matches Ok(buckets) ==> buckets.is_right() && buckets.panel() == panel,
{
    match Buckets::create(panel) {
        Some(buckets) => Ok(buckets),
        None => Err(create_error("the range has too many buckets for a panel")),
    }
}

impl SumDurations {
    pub fn create(panel: Panel) -> (operator: Self)
        requires
            panel.width > 0,
        ensures
            operator.invariant(),
            operator.definition() == sums_durations(panel),
            operator.history() == Seq::<Taken<RecordBatch, PartialSummaries>>::empty(),
    {
        SumDurations { panel, summaries: None, is_sent: false, history: Ghost(Seq::empty()) }
    }
}

/// Whether `times` and `durations` are the columns of `rows`.
spec fn are_values_of(
    times: Seq<Option<Microseconds>>,
    durations: Seq<Option<i32>>,
    rows: Seq<Row>,
) -> bool {
    &&& times.len() == rows.len()
    &&& durations.len() == rows.len()
    &&& forall|i: int|
        0 <= i < rows.len() ==> {
            &&& (#[trigger] rows[i])[0] == value_or_null(times[i])
            &&& rows[i][1] == value_or_null(durations[i])
        }
}

/// Adds the rows of a batch that are in the range.
fn add_rows(partial: &mut PartialSummaries, buckets: &Buckets, batch: &RecordBatch) -> (result:
    Result<(), UnaryError>)
    requires
        old(partial).is_right(buckets.panel()),
        buckets.is_right(),
        batch.column_types() == request_row_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_request_row(#[trigger] batch.rows()[i]),
    ensures
        result is Ok ==> {
            &&& final(partial).is_right(buckets.panel())
            &&& final(partial).rows@ == old(partial).rows@.add(
                batch.rows().to_multiset().filter(
                    |row: Row| buckets.panel().range.contains_row(row),
                ),
            )
        },
{
    let ghost rows = batch.rows();
    let ghost before = partial.rows@;
    let ghost passes = |row: Row| buckets.panel().range.contains_row(row);
    let range = buckets.get_range();
    proof {
        assert(rows.take(0) =~= Seq::empty());
        assert(before.add(rows.take(0).to_multiset().filter(passes)) =~= before);
    }
    let times = batch.read_column::<Microseconds>(0);
    let durations = batch.read_column::<i32>(1);
    let row_count = batch.count_rows();
    for i in 0..row_count
        invariant
            row_count == rows.len(),
            are_values_of(times@, durations@, rows),
            forall|i: int| 0 <= i < rows.len() ==> is_request_row(#[trigger] rows[i]),
            buckets.is_right(),
            range == buckets.panel().range,
            passes == (|row: Row| buckets.panel().range.contains_row(row)),
            partial.is_right(buckets.panel()),
            partial.rows@ == before.add(rows.take(i as int).to_multiset().filter(passes)),
    {
        let ghost row = rows[i as int];
        let ghost rows_before = partial.rows@;
        assert(is_request_row(row));
        let time = times.read(i);
        if let Some(time) = time {
            if range.contains(Some(time)) {
                let duration = durations.read(i);
                partial.add_row(buckets, time, duration, Ghost(row))?;
            }
        }
        proof {
            assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
            assert(partial.rows@ =~= before.add(rows.take(i + 1).to_multiset().filter(passes)));
        }
    }
    assert(rows.take(rows.len() as int) =~= rows);
    Ok(())
}

impl SumDurations {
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

#[cfg(verus_only)]
impl operator::UnarySpecImpl<RecordBatch, PartialSummaries> for SumDurations {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialSummaries> {
        sums_durations(self.panel)
    }

    closed spec fn invariant(&self) -> bool {
        let taken = rows_of_items(items_taken(self.history@), rows_to_sum(self.panel));
        &&& self.panel.width > 0
        &&& match self.summaries {
            Some((buckets, partial)) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& buckets.is_right()
                &&& buckets.panel() == self.panel
                &&& partial.is_right(self.panel)
                &&& partial.rows@ == taken
                &&& items_sent(self.history@) == Seq::<PartialSummaries>::empty()
            },
            None => {
                &&& self.is_sent == (self.history@.len() > 0)
                &&& self.is_sent ==> (sums_durations(self.panel).allows)(self.history@, true)
            },
        }
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, PartialSummaries>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<RecordBatch, PartialSummaries> for SumDurations {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<PartialSummaries>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        proof {
            taking_in_goes_on(before.history@, batch);
            assert(taken.push(batch).drop_last() =~= taken);
            if self.history@.len() == 0 {
                assert(taken =~= Seq::empty());
                assert(items_sent(self.history@) =~= Seq::empty());
            }
        }
        let (buckets, mut partial) = match self.summaries.take() {
            Some(summaries) => summaries,
            None => {
                let buckets = create_buckets(self.panel)?;
                (buckets, PartialSummaries::create(&buckets))
            },
        };
        assert(partial.rows@ == rows_of_items(taken, rows_to_sum(self.panel)));
        add_rows(&mut partial, &buckets, &batch)?;
        self.summaries = Some((buckets, partial));
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            assert(partial.rows@ == rows_of_items(
                taken.push(batch),
                rows_to_sum(self.panel),
            ));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<PartialSummaries>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        let Some((_, partial)) = self.summaries.take() else {
            return Ok(true);
        };
        sender.send(partial)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![partial]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![partial]);
            sending_goes_on(before.history@, seq![partial]);
            assert(Seq::<PartialSummaries>::empty() + seq![partial] =~= seq![partial]);
            rows_of_one_item(partial, rows_summed());
        }
        Ok(true)
    }
}

/// Creates the operator that sums, on the worker that runs it.
pub struct SumDurationsFactory {
    pub panel: Panel,
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<RecordBatch, PartialSummaries> for SumDurationsFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialSummaries> {
        sums_durations(self.panel)
    }

    open spec fn can_build(&self) -> bool {
        self.panel.width > 0
    }
}

impl UnaryFactory<RecordBatch, PartialSummaries> for SumDurationsFactory {
    type Unary = SumDurations;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<SumDurations> {
        Built::new(SumDurations::create(self.panel))
    }
}

pub proof fn sum_durations_is_proved()
    ensures
        is_proved::<RecordBatch, PartialSummaries, SumDurations>(),
{
    assert forall|operator: SumDurations| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

/// Returns a row for each bucket with a row, with the summary of all its rows.
pub open spec fn merges_summaries(
    panel: Panel,
) -> OperatorDefinition<PartialSummaries, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<PartialSummaries>, item: PartialSummaries| item.is_right(panel),
        allows: |history: Seq<Taken<PartialSummaries, RecordBatch>>, is_finished: bool|
            is_finished ==> all_rows(items_sent(history)).to_multiset() == aggregate(
                rows_of_items(items_taken(history), rows_summed()),
                panel.by_bucket(),
                summary_functions(),
            ),
    }
}

pub struct MergeSummaries {
    allocator: SlabAllocator,
    panel: Panel,
    /// `None` until the first summaries, and after the answer was sent.
    merged: Option<PartialSummaries>,
    is_sent: bool,
    history: Ghost<Seq<Taken<PartialSummaries, RecordBatch>>>,
}

impl MergeSummaries {
    pub fn create(panel: Panel) -> (operator: Self)
        requires
            panel.width > 0,
        ensures
            operator.invariant(),
            operator.definition() == merges_summaries(panel),
            operator.history() == Seq::<Taken<PartialSummaries, RecordBatch>>::empty(),
    {
        MergeSummaries { allocator: SlabAllocator::new(false), panel, merged: None, is_sent: false, history: Ghost(Seq::empty()) }
    }
}

/// The row that a panel shows for a bucket.
spec fn answer_row(panel: Panel, bucket: int, summary: Summary) -> Row {
    match summary.durations {
        Some(durations) => seq![
            Value::Timestamp(panel.start_of(bucket) * 1000),
            Value::Integer(durations.sum as int),
            Value::Integer(durations.min as int),
            Value::Integer(durations.max as int),
        ],
        None => seq![
            Value::Timestamp(panel.start_of(bucket) * 1000),
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    }
}

/// The row has the values of the functions for the rows of the bucket.
proof fn answer_row_is_right(panel: Panel, bucket: int, summary: Summary, rows: Rows)
    requires
        summary.is_right(panel.rows_of(rows, bucket)),
        are_request_rows(rows),
    ensures
        answer_row(panel, bucket, summary) == panel.key_of(bucket) + evaluate_aggregates(
            summary_functions(),
            panel.rows_of(rows, bucket),
        ),
{
    let group = panel.rows_of(rows, bucket);
    let functions = summary_functions();
    assert(has_only_integers(duration(), group)) by {
        assert forall|row: Row| #[trigger] group.count(row) > 0 implies evaluate(duration(), row)
            == Value::Null || evaluate(duration(), row) is Integer by {
            assert(rows.count(row) > 0);
            assert(is_request_row(row));
        }
    }
    if let Some(durations) = summary.durations {
        extreme_is_found(durations.min as int, duration(), CompareType::LessEqual, group);
        extreme_is_found(durations.max as int, duration(), CompareType::GreaterEqual, group);
    }
    let values = evaluate_aggregates(functions, group);
    assert(values[0] == evaluate_aggregate(functions[0], group));
    assert(values[1] == evaluate_aggregate(functions[1], group));
    assert(values[2] == evaluate_aggregate(functions[2], group));
    assert(answer_row(panel, bucket, summary) =~= panel.key_of(bucket) + values);
}

/// Whether `shown` are the buckets before `end` with a row, each once.
spec fn are_buckets_with_rows(shown: Seq<int>, summaries: Seq<Summary>, end: int) -> bool {
    &&& forall|k: int|
        0 <= k < shown.len() ==> 0 <= #[trigger] shown[k] < end && summaries[shown[k]].has_rows
    &&& forall|k: int, l: int| 0 <= k < l < shown.len() ==> shown[k] < shown[l]
    &&& forall|i: int|
        0 <= i < end && (#[trigger] summaries[i]).has_rows ==> shown.contains(i)
}

proof fn shown_buckets_are_the_groups(
    panel: Panel,
    shown: Seq<int>,
    partial: PartialSummaries,
)
    requires
        panel.width > 0,
        partial.is_right(panel),
        are_buckets_with_rows(shown, partial.summaries@, partial.summaries.len() as int),
    ensures
        are_group_keys(
            shown.map_values(|i: int| panel.key_of(i)),
            partial.rows@,
            panel.by_bucket(),
        ),
{
    let keys = shown.map_values(|i: int| panel.key_of(i));
    let rows = partial.rows@;
    assert forall|k: int, l: int| 0 <= k < keys.len() && 0 <= l < keys.len() && k != l implies keys[k]
        != keys[l] by {
        if keys[k] == keys[l] {
            panel.buckets_have_their_own_keys(shown[k], shown[l]);
        }
    }
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies keys.contains(
        evaluate_group_key(panel.by_bucket(), row),
    ) by {
        assert(panel.is_in_a_bucket(row));
        let i = choose|i: int|
            0 <= i < panel.bucket_count() && evaluate_group_key(panel.by_bucket(), row)
                == #[trigger] panel.key_of(i);
        assert(panel.rows_of(rows, i).count(row) > 0);
        assert(partial.summaries[i].has_rows);
        assert(keys[shown.index_of(i)] == panel.key_of(i));
    }
    assert forall|k: int| 0 <= k < keys.len() implies select_group(
        rows,
        panel.by_bucket(),
        #[trigger] keys[k],
    ).len() > 0 by {
        let i = shown[k];
        assert(partial.summaries[i].is_right(panel.rows_of(rows, i)));
    }
}

/// The columns of the answer, by row.
struct AnswerColumns {
    starts: ColumnBuilder<'static, Microseconds>,
    sums: ColumnBuilder<'static, i128>,
    mins: ColumnBuilder<'static, i32>,
    maxs: ColumnBuilder<'static, i32>,
}

impl AnswerColumns {
    spec fn len(&self) -> nat {
        self.starts@.len()
    }

    spec fn has_row(&self, k: int, start: int, durations: Option<Durations>) -> bool {
        &&& self.starts@[k] == Value::Timestamp(start * 1000)
        &&& match durations {
            Some(durations) => {
                &&& self.sums@[k] == Value::Integer(durations.sum as int)
                &&& self.mins@[k] == Value::Integer(durations.min as int)
                &&& self.maxs@[k] == Value::Integer(durations.max as int)
            },
            None => self.sums@[k] == Value::Null && self.mins@[k] == Value::Null && self.maxs@[k]
                == Value::Null,
        }
    }

    spec fn have_same_length(&self) -> bool {
        &&& self.sums@.len() == self.len()
        &&& self.mins@.len() == self.len()
        &&& self.maxs@.len() == self.len()
    }

    spec fn have_capacity(&self, capacity: nat) -> bool {
        &&& self.starts.capacity() == capacity
        &&& self.sums.capacity() == capacity
        &&& self.mins.capacity() == capacity
        &&& self.maxs.capacity() == capacity
    }

    fn add_row(
        &mut self,
        allocator: &mut SlabAllocator,
        start: Microseconds,
        durations: Option<Durations>,
        capacity: Ghost<nat>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).have_same_length(),
            old(self).have_capacity(capacity@),
            old(self).len() < capacity@,
        ensures
            result is Ok ==> {
                &&& final(self).have_same_length()
                &&& final(self).have_capacity(capacity@)
                &&& final(self).len() == old(self).len() + 1
                &&& final(self).has_row(old(self).len() as int, start.0 as int, durations)
                &&& forall|k: int, start: int, durations: Option<Durations>|
                    0 <= k < old(self).len() && old(self).has_row(k, start, durations)
                        ==> #[trigger] final(self).has_row(k, start, durations)
            },
    {
        self.starts.push(allocator, Some(start))?;
        match durations {
            Some(Durations { sum, min, max }) => {
                self.sums.push(allocator, Some(sum))?;
                self.mins.push(allocator, Some(min))?;
                self.maxs.push(allocator, Some(max))?;
            },
            None => {
                self.sums.push(allocator, None)?;
                self.mins.push(allocator, None)?;
                self.maxs.push(allocator, None)?;
            },
        }
        Ok(())
    }
}

/// Creates a batch with a row for each bucket that has one.
fn create_answer(
    allocator: &mut SlabAllocator,
    partial: PartialSummaries,
    buckets: &Buckets,
) -> (answer: Result<RecordBatch, UnaryError>)
    requires
        buckets.is_right(),
        partial.is_right(buckets.panel()),
    ensures
        answer matches Ok(answer) ==> answer.rows().to_multiset() == aggregate(
            partial.rows@,
            buckets.panel().by_bucket(),
            summary_functions(),
        ),
{
    let ghost panel = buckets.panel();
    let ghost summaries = partial.summaries@;
    let ghost mut shown = Seq::<int>::empty();
    let count = buckets.count();
    if count > MAX_NEW_ROWS {
        return Err(create_error("more buckets than a batch has rows"));
    }
    let mut columns = AnswerColumns {
        starts: ColumnBuilder::new(allocator, count),
        sums: ColumnBuilder::new(allocator, count),
        mins: ColumnBuilder::new(allocator, count),
        maxs: ColumnBuilder::new(allocator, count),
    };
    for i in 0..count
        invariant
            buckets.is_right(),
            panel == buckets.panel(),
            summaries == partial.summaries@,
            count == summaries.len(),
            count == panel.bucket_count(),
            columns.have_same_length(),
            columns.have_capacity(count as nat),
            columns.len() == shown.len(),
            shown.len() <= i,
            are_buckets_with_rows(shown, summaries, i as int),
            forall|k: int|
                0 <= k < shown.len() ==> columns.has_row(
                    k,
                    panel.start_of(#[trigger] shown[k]),
                    summaries[shown[k]].durations,
                ),
    {
        let summary = partial.summaries[i];
        if summary.has_rows {
            let ghost earlier = shown;
            columns.add_row(
                allocator,
                buckets.find_start(i),
                summary.durations,
                Ghost(count as nat),
            )?;
            proof {
                shown = earlier.push(i as int);
                assert(shown[earlier.len() as int] == i);
                assert forall|other: int|
                    0 <= other < i + 1 && (
                    #[trigger] summaries[other]).has_rows implies shown.contains(other) by {
                    if other < i {
                        assert(shown[earlier.index_of(other)] == other);
                    }
                }
                assert forall|k: int| 0 <= k < shown.len() implies columns.has_row(
                    k,
                    panel.start_of(#[trigger] shown[k]),
                    summaries[shown[k]].durations,
                ) by {
                    if k < earlier.len() {
                        assert(shown[k] == earlier[k]);
                    }
                }
            }
        }
    }
    let AnswerColumns { starts, sums, mins, maxs } = columns;
    let new_columns = vec![
        starts.finish(),
        sums.finish(),
        mins.finish(),
        maxs.finish(),
    ];
    let ghost created = new_columns@;
    let answer = RecordBatch::create(new_columns);
    proof {
        let keys = shown.map_values(|i: int| panel.key_of(i));
        let expected = aggregate_each(keys, partial.rows@, panel.by_bucket(), summary_functions());
        assert forall|k: int| 0 <= k < shown.len() implies answer.rows()[k] == #[trigger]
            expected[k] by {
            let bucket = shown[k];
            assert(columns.has_row(k, panel.start_of(bucket), summaries[bucket].durations));
            assert(answer.rows()[k] =~= seq![
                created[0].values()[k],
                created[1].values()[k],
                created[2].values()[k],
                created[3].values()[k],
            ]);
            assert(answer.rows()[k] =~= answer_row(panel, bucket, summaries[bucket]));
            answer_row_is_right(panel, bucket, summaries[bucket], partial.rows@);
        }
        assert(answer.rows() =~= expected);
        shown_buckets_are_the_groups(panel, shown, partial);
        a_row_for_each_key_is_the_aggregate(
            keys,
            partial.rows@,
            panel.by_bucket(),
            summary_functions(),
        );
    }
    Ok(answer)
}

impl MergeSummaries {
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
            no_rows_have_no_groups(self.panel.by_bucket(), summary_functions());
        }
    }
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<PartialSummaries, RecordBatch> for MergeSummaries {
    closed spec fn definition(&self) -> OperatorDefinition<PartialSummaries, RecordBatch> {
        merges_summaries(self.panel)
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.panel.width > 0
        &&& match self.merged {
            Some(merged) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& merged.is_right(self.panel)
                &&& merged.rows@ == rows_of_items(items_taken(self.history@), rows_summed())
                &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            },
            None => {
                &&& self.is_sent == (self.history@.len() > 0)
                &&& self.is_sent ==> (merges_summaries(self.panel).allows)(self.history@, true)
            },
        }
    }

    closed spec fn history(&self) -> Seq<Taken<PartialSummaries, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<PartialSummaries, RecordBatch> for MergeSummaries {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        partial: PartialSummaries,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        proof {
            taking_in_goes_on(before.history@, partial);
            assert(taken.push(partial).drop_last() =~= taken);
            if self.history@.len() == 0 {
                assert(taken =~= Seq::empty());
                assert(items_sent(self.history@) =~= Seq::empty());
                assert(taken.push(partial) =~= seq![partial]);
                rows_of_one_item(partial, rows_summed());
            }
        }
        self.history = Ghost(before.history@.push(Taken { item: partial, sent: Seq::empty() }));
        let merged = match self.merged.take() {
            Some(mut merged) => {
                merged.merge(&partial, Ghost(self.panel))?;
                merged
            },
            None => partial,
        };
        self.merged = Some(merged);
        assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        let Some(merged) = self.merged.take() else {
            return Ok(true);
        };
        let answer = create_answer(&mut self.allocator, merged, &create_buckets(self.panel)?)?;
        sender.send(answer)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![answer]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![answer]);
            sending_goes_on(before.history@, seq![answer]);
            assert(Seq::<RecordBatch>::empty() + seq![answer] =~= seq![answer]);
            rows_of_one(answer);
        }
        Ok(true)
    }
}

/// Creates the operator that merges, on the worker that runs it.
pub struct MergeSummariesFactory {
    pub panel: Panel,
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<PartialSummaries, RecordBatch> for MergeSummariesFactory {
    open spec fn definition(&self) -> OperatorDefinition<PartialSummaries, RecordBatch> {
        merges_summaries(self.panel)
    }

    open spec fn can_build(&self) -> bool {
        self.panel.width > 0
    }
}

impl UnaryFactory<PartialSummaries, RecordBatch> for MergeSummariesFactory {
    type Unary = MergeSummaries;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<MergeSummaries> {
        Built::new(MergeSummaries::create(self.panel))
    }
}

pub proof fn merge_summaries_is_proved()
    ensures
        is_proved::<PartialSummaries, RecordBatch, MergeSummaries>(),
{
    assert forall|operator: MergeSummaries| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
