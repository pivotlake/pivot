//! The operator that keeps the services of the log rows in a range of time.

#[cfg(verus_only)]
use super::super::scan_table::rows_in;
use super::super::time_range::TimeRange;
#[cfg(verus_only)]
use super::log_rows::{is_log_row, log_row_types, only_service};
#[cfg(verus_only)]
use crate::facts::arrivals::{rows_of_one, rows_of_two_lists, taking_in_and_sending_goes_on};
#[cfg(verus_only)]
use crate::facts::projected_rows::project_each;
#[cfg(verus_only)]
use crate::facts::row_bags::{
    add_passing_position, are_passing_positions, passing_positions_select_filter, rows_at,
    rows_of_items,
};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::pick_columns;
use crate::pipeline::column::Column;
use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, is_null_or, value_or_null};
#[cfg(verus_only)]
use crate::pipeline::operator;
use crate::pipeline::operator::Taken;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, all_rows, is_proved, items_sent, items_taken,
    sent_between,
};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, project};
use crate::sql::value::Row;
#[cfg(verus_only)]
use crate::sql::value::Rows;
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The services of the rows of a batch in `range`.
pub open spec fn services_in(range: TimeRange) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch|
        project(
            rows_in()(batch).filter(|row: Row| range.contains_row(row)),
            only_service(),
        )
}

/// Sends the service of each row in the range.
pub open spec fn keeps_services(range: TimeRange) -> OperatorDefinition<RecordBatch, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == log_row_types()
                &&& forall|i: int| 0 <= i < item.rows().len() ==>
                    is_log_row(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool|
            {
                &&& all_rows(items_sent(history)).to_multiset() == rows_of_items(
                    items_taken(history),
                    services_in(range),
                )
                &&& forall|i: int|
                    0 <= i < items_sent(history).len() ==> (#[trigger] items_sent(
                        history,
                    )[i]).column_types() == seq![Type::Utf8]
            },
    }
}

pub struct KeepServices {
    allocator: SlabAllocator,
    range: TimeRange,
    /// The rows of one batch that are in the range. It is here to use its memory again.
    positions: Vec<u32>,
    history: Ghost<Seq<Taken<RecordBatch, RecordBatch>>>,
}

/// How many rows of a batch are in a range.
enum RowsInRange {
    All,
    Nothing,
    Several,
}

spec fn are_times_of(times: Seq<Option<Microseconds>>, rows: Seq<Row>) -> bool {
    &&& times.len() == rows.len()
    &&& forall|i: int| 0 <= i < rows.len() ==> is_log_row(#[trigger] rows[i])
    &&& forall|i: int|
        0 <= i < rows.len() ==> (#[trigger] rows[i])[0] == value_or_null(times[i])
}

/// Most batches of a table that is sorted by time are on one side of the range or in it.
fn check_times(
    range: TimeRange,
    times: &Column<Microseconds>,
    rows: Ghost<Seq<Row>>,
) -> (found: RowsInRange)
    requires
        are_times_of(times@, rows@),
    ensures
        found is All ==> forall|i: int|
            0 <= i < rows@.len() ==> range.contains_row(#[trigger] rows@[i]),
        found is Nothing ==> forall|i: int|
            0 <= i < rows@.len() ==> !range.contains_row(#[trigger] rows@[i]),
{
    if times.has_nulls() {
        return RowsInRange::Several;
    }
    let values = times.as_slice();
    let mut are_all = true;
    let mut is_any = false;
    for i in 0..values.len()
        invariant
            are_times_of(times@, rows@),
            values.len() == rows@.len(),
            forall|row: int| 0 <= row < times@.len() ==> #[trigger] times@[row] is Some,
            forall|row: int|
                0 <= row < values.len() && times@[row] is Some ==> #[trigger] values[row]
                    == times@[row]->Some_0,
            are_all ==> forall|row: int|
                0 <= row < i ==> range.contains_row(#[trigger] rows@[row]),
            !is_any ==> forall|row: int|
                0 <= row < i ==> !range.contains_row(#[trigger] rows@[row]),
    {
        let time = values[i];
        let is_in_range = (range.start.0 <= time.0) & (time.0 < range.end.0);
        assert(times@[i as int] == Some(time));
        assert(rows@[i as int][0] == time.sql_value());
        assert(is_in_range == range.contains_row(rows@[i as int]));
        are_all &= is_in_range;
        is_any |= is_in_range;
    }
    if are_all {
        RowsInRange::All
    } else if is_any {
        RowsInRange::Several
    } else {
        RowsInRange::Nothing
    }
}

impl KeepServices {
    pub fn create(range: TimeRange) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == keeps_services(range),
            operator.history() == Seq::<Taken<RecordBatch, RecordBatch>>::empty(),
    {
        let operator = KeepServices {
            allocator: SlabAllocator::new(false),
            range,
            positions: Vec::new(),
            history: Ghost(Seq::empty()),
        };
        proof {
            let history = operator.history@;
            assert(items_sent(history) =~= Seq::empty());
            assert(items_taken(history) =~= Seq::empty());
            assert(all_rows(items_sent(history)).to_multiset() =~= Multiset::empty());
        }
        operator
    }

    fn find_positions<'a>(&mut self, times: &'a Column<'a, Microseconds>, rows: Ghost<Seq<Row>>, row_count: u32)
        requires
            row_count == rows@.len(),
            are_times_of(times@, rows@),
        ensures
            final(self).range == old(self).range,
            final(self).history == old(self).history,
            are_passing_positions(
                final(self).positions@,
                rows@,
                |row: Row| old(self).range.contains_row(row),
                rows@.len() as int,
            ),
    {
        let ghost passes = |row: Row| old(self).range.contains_row(row);
        self.positions.clear();
        for row in 0..row_count
            invariant
                row_count == rows@.len(),
                are_times_of(times@, rows@),
                self.range == old(self).range,
                self.history == old(self).history,
                passes == (|row: Row| old(self).range.contains_row(row)),
                are_passing_positions(self.positions@, rows@, passes, row as int),
        {
            proof {
                assert(is_log_row(rows@[row as int]));
                add_passing_position(self.positions@, rows@, passes, row);
            }
            if self.range.contains(times.read(row)) {
                self.positions.push(row);
            }
        }
    }

    /// The services of the rows in the range, or nothing if there are none.
    fn keep(&mut self, batch: &RecordBatch) -> (result: Result<Option<RecordBatch>, UnaryError>)
        requires
            batch.column_types() == log_row_types(),
            forall|i: int| 0 <= i < batch.rows().len() ==> is_log_row(#[trigger] batch.rows()[i]),
        ensures
            final(self).range == old(self).range,
            final(self).history == old(self).history,
            result matches Ok(kept) ==> {
                let passing = batch.rows().to_multiset().filter(
                    |row: Row| old(self).range.contains_row(row),
                );
                match kept {
                    Some(kept) => {
                        &&& kept.rows().to_multiset() == project(passing, only_service())
                        &&& kept.column_types() == seq![Type::Utf8]
                    },
                    None => project(passing, only_service()) == Multiset::<Row>::empty(),
                }
            },
    {
        let ghost rows = batch.rows();
        let ghost passes = |row: Row| self.range.contains_row(row);
        let times = batch.read_column::<Microseconds>(0);
        let found = check_times(self.range, &times, Ghost(rows));
        if let RowsInRange::Nothing = found {
            proof {
                nothing_passes(rows, passes);
            }
            return Ok(None);
        }
        let services = batch.project(&[1]).unwrap();
        assert([1usize]@ =~= seq![1usize]);
        assert(services.column_types() =~= seq![Type::Utf8]);
        if let RowsInRange::All = found {
            proof {
                everything_passes(rows, passes);
                pick_services(rows);
            }
            return Ok(Some(services));
        }
        self.find_positions(&times, Ghost(rows), batch.count_rows());
        let kept = services.select_rows(&mut self.allocator, &self.positions)?;
        proof {
            passing_positions_select_filter(self.positions@, rows, passes);
            let passing = rows_at(rows, self.positions@);
            pick_services(passing);
            assert(kept.rows() =~= passing.map_values(|row: Row| pick_columns(row, seq![1usize])));
        }
        Ok(Some(kept))
    }
}

proof fn pick_services(rows: Seq<Row>)
    ensures
        rows.map_values(|row: Row| pick_columns(row, seq![1usize])).to_multiset() == project(
            rows.to_multiset(),
            only_service(),
        ),
{
    project_each(rows, only_service());
    assert forall|row: Row| #[trigger] evaluate_each(only_service(), row) == pick_columns(
        row,
        seq![1usize],
    ) by {
        assert(evaluate_each(only_service(), row) =~= pick_columns(row, seq![1usize]));
    }
    assert(rows.map_values(|row: Row| pick_columns(row, seq![1usize])) =~= rows.map_values(
        |row: Row| evaluate_each(only_service(), row),
    ));
}

proof fn everything_passes(rows: Seq<Row>, passes: spec_fn(Row) -> bool)
    requires
        forall|i: int| 0 <= i < rows.len() ==> passes(#[trigger] rows[i]),
    ensures
        rows.to_multiset().filter(passes) == rows.to_multiset(),
{
    assert forall|row: Row| rows.to_multiset().count(row) > 0 implies #[trigger] passes(row) by {
        assert(rows.contains(row));
    }
    assert(rows.to_multiset().filter(passes) =~= rows.to_multiset());
}

proof fn nothing_passes(rows: Seq<Row>, passes: spec_fn(Row) -> bool)
    requires
        forall|i: int| 0 <= i < rows.len() ==> !passes(#[trigger] rows[i]),
    ensures
        project(rows.to_multiset().filter(passes), only_service()) == Multiset::<Row>::empty(),
{
    assert forall|row: Row| rows.to_multiset().count(row) > 0 implies !#[trigger] passes(row) by {
        assert(rows.contains(row));
    }
    assert(rows.to_multiset().filter(passes) =~= Multiset::empty());
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<RecordBatch, RecordBatch> for KeepServices {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        keeps_services(self.range)
    }

    closed spec fn invariant(&self) -> bool {
        (keeps_services(self.range).allows)(self.history@, true)
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, RecordBatch> for KeepServices {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let kept = self.keep(&batch)?;
        let ghost mut sent: Seq<RecordBatch> = Seq::empty();
        assert(all_rows(sent).to_multiset() =~= Multiset::empty());
        if let Some(kept) = kept {
            proof {
                sent = seq![kept];
                rows_of_one(kept);
            }
            sender.send(kept)?;
        }
        self.history = Ghost(before.history@.push(Taken { item: batch, sent }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= sent);
            taking_in_and_sending_goes_on(before.history@, batch, sent);
            let earlier = items_sent(before.history@);
            rows_of_two_lists(earlier, sent);
            vstd::seq_lib::lemma_multiset_commutative(all_rows(earlier), all_rows(sent));
            let taken = items_taken(before.history@);
            assert(taken.push(batch).drop_last() =~= taken);
        }
        Ok(())
    }
}

/// Creates the filter on the worker that runs it.
pub struct KeepServicesFactory {
    pub range: TimeRange,
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<RecordBatch, RecordBatch> for KeepServicesFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        keeps_services(self.range)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RecordBatch, RecordBatch> for KeepServicesFactory {
    type Unary = KeepServices;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<KeepServices> {
        Built::new(KeepServices::create(self.range))
    }
}

pub proof fn keep_services_is_proved()
    ensures
        is_proved::<RecordBatch, RecordBatch, KeepServices>(),
{
}

} // verus!
