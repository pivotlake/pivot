//! The operator that keeps the services of the log rows in a range of time.

use super::time_range::TimeRange;
use super::log_rows::{is_log_row, log_row_types, only_service};
use sql_semantics::facts::arrivals::{
    rows_in, rows_of_one, rows_of_two_lists, taking_in_and_sending_goes_on,
};
use sql_semantics::facts::projected_rows::project_each;
use sql_semantics::facts::row_bags::{
    add_passing_position, are_passing_positions, passing_positions_select_filter, rows_at,
    rows_of_items,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::examples::many_at_once::find_in_range;
use sql_semantics::examples::many_at_once::range_rows::is_in_range;
use sql_semantics::pipeline::column::{Column, CountedInteger};
use sql_semantics::pipeline::column_value::Microseconds;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::Taken;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, all_rows, is_proved, items_sent, items_taken,
    sent_between,
};
use sql_semantics::pipeline::ring_memory::{SlabAllocator, SlabValues, create_slab_column};
use sql_semantics::simd::marked_rows::{MarkedRows, list_passing};
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::Row;
use sql_semantics::sql::value::Rows;
use arrow_array::RecordBatch;
use dispatch::arrays::SlabColumn;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
};
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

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
    /// Created for the first batch that has rows in the range and others.
    marked: Option<MarkedRows>,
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
        !(found is Nothing) ==> range.start.0 < range.end.0,
{
    if range.start.0 >= range.end.0 {
        return RowsInRange::Nothing;
    }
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
            marked: None,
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

    spec fn has_complete_marks(&self) -> bool {
        self.marked matches Some(marked) ==> marked.is_complete()
    }

    /// The rows in the range, which has a start before its end. These are the first of the numbers
    /// that it returns, and it says how many.
    fn find_positions<'a>(
        &mut self,
        times: &'a Column<'a, Microseconds>,
        rows: Ghost<Seq<Row>>,
        row_count: u32,
    ) -> (result: Result<(SlabColumn<u32>, usize), UnaryError>)
        requires
            old(self).has_complete_marks(),
            old(self).range.start.0 < old(self).range.end.0,
            row_count == rows@.len(),
            are_times_of(times@, rows@),
        ensures
            final(self).range == old(self).range,
            final(self).history == old(self).history,
            result is Ok ==> final(self).has_complete_marks(),
            result matches Ok((positions, count)) ==> {
                &&& count <= positions.values().len()
                &&& are_passing_positions(
                    positions.values().take(count as int),
                    rows@,
                    |row: Row| old(self).range.contains_row(row),
                    rows@.len() as int,
                )
            },
    {
        let integers = Microseconds::as_integers(times.as_slice());
        let (low, high) = (self.range.start.0, self.range.end.0 - 1);
        // `find_in_range` always writes eight numbers at once.
        let len = row_count as usize + 8;
        let mut positions = create_slab_column(&mut self.allocator, len)?;
        let marked = match self.marked.take() {
            Some(marked) => marked,
            None => MarkedRows::new(&mut self.allocator)?,
        };
        let rows_found = positions.spare_mut(len);
        let count = find_in_range(times, integers, low, high, &marked, rows_found);
        self.marked = Some(marked);
        proof {
            let passes = |row: Row| old(self).range.contains_row(row);
            let is_listed = is_in_range(times@, integers@, low, high);
            assert forall|row: int| 0 <= row < rows@.len() implies #[trigger] is_listed(row)
                == passes(rows@[row]) by {
                assert(rows@[row][0] == value_or_null(times@[row]));
            }
            listed_rows_pass(rows@, passes, is_listed, rows@.len() as int);
            assert(positions.values().take(count as int) =~= list_passing(
                is_listed,
                0,
                rows@.len() as int,
            ));
        }
        Ok((positions, count))
    }

    /// The services of the rows in the range, or nothing if there are none.
    fn keep(&mut self, batch: &RecordBatch) -> (result: Result<Option<RecordBatch>, UnaryError>)
        requires
            old(self).has_complete_marks(),
            batch.column_types() == log_row_types(),
            forall|i: int| 0 <= i < batch.rows().len() ==> is_log_row(#[trigger] batch.rows()[i]),
        ensures
            final(self).range == old(self).range,
            final(self).history == old(self).history,
            result is Ok ==> final(self).has_complete_marks(),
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
        let (positions, count) = self.find_positions(&times, Ghost(rows), batch.count_rows())?;
        let positions = slice_subrange(positions.as_slice(), 0, count);
        let kept = services.select_rows(&mut self.allocator, positions)?;
        proof {
            passing_positions_select_filter(positions@, rows, passes);
            let passing = rows_at(rows, positions@);
            pick_services(passing);
            assert(kept.rows() =~= passing.map_values(|row: Row| pick_columns(row, seq![1usize])));
        }
        Ok(Some(kept))
    }
}

/// The numbers of the rows that pass, as a list of positions.
proof fn listed_rows_pass(
    rows: Seq<Row>,
    passes: spec_fn(Row) -> bool,
    is_listed: spec_fn(int) -> bool,
    end: int,
)
    requires
        0 <= end <= rows.len() <= u32::MAX,
        forall|row: int| 0 <= row < rows.len() ==> #[trigger] is_listed(row) == passes(rows[row]),
    ensures
        are_passing_positions(list_passing(is_listed, 0, end), rows, passes, end),
    decreases end,
{
    if end > 0 {
        listed_rows_pass(rows, passes, is_listed, end - 1);
        assert(is_listed(end - 1) == passes(rows[end - 1]));
        add_passing_position(
            list_passing(is_listed, 0, end - 1),
            rows,
            passes,
            (end - 1) as u32,
        );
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

impl operator::UnarySpecImpl<RecordBatch, RecordBatch> for KeepServices {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        keeps_services(self.range)
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.has_complete_marks()
        &&& (keeps_services(self.range).allows)(self.history@, true)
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
