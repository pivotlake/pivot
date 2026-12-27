//! A filter that runs after pivot's scan. The scan gets the condition too, so it skips what it
//! can, and the operator checks each row that is left.

use super::integer_equals::IntegerEquals;
#[cfg(verus_only)]
use super::partial_results::{passing_rows_in, received_rows_were_scanned};
use super::passing_rows::find_passing_positions;
#[cfg(verus_only)]
use super::query_definition::{QueryDefinition, accepts_table};
#[cfg(verus_only)]
use super::scan_table::{
    a_scan_is_a_projection, rows_in, rows_of_workers_are_rows_of_batches, rows_with_columns,
    scanned_rows_are_from_the_table,
};
#[cfg(verus_only)]
use crate::facts::arrivals::{
    received_batches_have_types, rows_of_one, rows_of_two_lists, rows_of_workers_are_rows_of_items,
    taking_in_and_sending_goes_on,
};
#[cfg(verus_only)]
use crate::facts::projected_rows::all_columns_are_the_row;
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, passing_positions_select_filter,
    rows_at, rows_of_items, rows_of_lists, same_rows_of_each,
};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::{has_columns, pick_columns};
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{arrives_at_any_worker, operator_can_send, operators_can_send};
#[cfg(verus_only)]
use crate::pipeline::column_value::is_null_or;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, Taken, VerifiedOperator,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{
    all_rows, items_sent, items_taken, nothing_was_sent, sent_between,
};
#[cfg(verus_only)]
use crate::query::{rows_of_workers, table_rows};
use crate::scan::scan_condition::ScanCondition;
#[cfg(verus_only)]
use crate::scan::scan_condition::condition_expressions;
use crate::scan::scan_operators::Table;
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, filter, passes_all, read_columns};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn passes_query(query: IntegerEquals) -> spec_fn(Row) -> bool {
    |row: Row| passes_all(query.conditions(), row)
}

/// Sends the rows that pass the condition of `query`.
pub ghost struct KeepRowsDefinition {
    pub query: IntegerEquals,
}

impl OperatorDefinition<RecordBatch, RecordBatch> for KeepRowsDefinition {
    open spec fn accepts(&self, earlier: Seq<RecordBatch>, item: RecordBatch) -> bool {
        &&& self.query.accepts_types(item.column_types())
        &&& forall|i: int|
            0 <= i < item.rows().len() ==> self.query.accepts(#[trigger] item.rows()[i])
    }

    open spec fn allows(&self, history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool) -> bool {
        all_rows(items_sent(history)).to_multiset() == rows_of_items(
            items_taken(history),
            passing_rows_in(passes_query(self.query)),
        )
    }
}

pub struct KeepRows {
    allocator: SlabAllocator,
    query: IntegerEquals,
    history: Ghost<Seq<Taken<RecordBatch, RecordBatch>>>,
}

impl KeepRows {
    pub fn create(query: IntegerEquals) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == (KeepRowsDefinition { query }),
            operator.history() == Seq::<Taken<RecordBatch, RecordBatch>>::empty(),
    {
        let operator = KeepRows {
            allocator: SlabAllocator::new(false),
            query,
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
}

impl VerifiedOperator<RecordBatch, RecordBatch, KeepRowsDefinition> for KeepRows {
    closed spec fn definition(&self) -> KeepRowsDefinition {
        KeepRowsDefinition { query: self.query }
    }

    closed spec fn invariant(&self) -> bool {
        OperatorDefinition::<RecordBatch, RecordBatch>::allows(
            &KeepRowsDefinition { query: self.query },
            self.history@,
            true,
        )
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }

    proof fn sends_what_is_defined(&self) {
    }

    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume<S: Sender<RecordBatch>>(&mut self, batch: RecordBatch, sender: &mut S, io: &mut OperatorIO) -> Result<
        (),
        OperatorError,
    > {
        let ghost before = *self;
        let ghost rows = batch.rows();
        let ghost passes = passes_query(self.query);
        let positions = find_passing_positions(&self.query, &batch, self.query.column, Ghost(rows));
        proof {
            passing_positions_select_filter(positions@, rows, passes);
        }
        let ghost mut sent: Seq<RecordBatch> = Seq::empty();
        assert(all_rows(sent) =~= Seq::empty());
        if !positions.is_empty() {
            let kept = batch.select_rows(&mut self.allocator, &positions)?;
            proof {
                assert(kept.rows() =~= rows_at(rows, positions@));
                sent = seq![kept];
                rows_of_one(kept);
            }
            sender.send(kept)?;
        } else {
            assert(rows_at(rows, positions@) =~= Seq::empty());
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

    fn run<S: Sender<RecordBatch>>(&mut self, sender: &mut S, io: &mut OperatorIO) -> Result<
        bool,
        OperatorError,
    > {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(false)
    }

    fn finish<S: Sender<RecordBatch>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

/// Dropping some rows that fail before the filter changes nothing.
proof fn filter_does_not_need_failing_rows(scanned: Rows, all: Rows, passes: spec_fn(Row) -> bool)
    requires
        scanned.subset_of(all),
        all.filter(passes).subset_of(scanned),
    ensures
        scanned.filter(passes) == all.filter(passes),
{
    assert forall|row: Row| #[trigger] scanned.filter(passes).count(row) == all.filter(passes).count(
        row,
    ) by {
        assert(all.filter(passes).count(row) <= scanned.count(row) <= all.count(row));
    }
    assert(scanned.filter(passes) =~= all.filter(passes));
}

/// If the operators keep the passing rows of what they receive, then together they send
/// those of all batches of the scan.
proof fn kept_rows_are_the_passing_rows(
    query: IntegerEquals,
    scanned: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<RecordBatch>>,
)
    requires
        arrives_at_any_worker(scanned, received, true),
        operators_can_send(
            Seq::new(received.len(), |w: int| KeepRowsDefinition { query }),
            received,
            sent,
            true,
        ),
    ensures
        rows_of_workers(sent) == rows_of_workers(scanned).filter(passes_query(query)),
{
    let passes = passes_query(query);
    let passing = passing_rows_in(passes);
    let definitions = Seq::new(received.len(), |w: int| KeepRowsDefinition { query });
    assert forall|w: int| 0 <= w < sent.len() implies all_rows(#[trigger] sent[w]).to_multiset()
        == rows_of_items(received[w], passing) by {
        assert(operator_can_send(definitions[w], received[w], sent[w], true));
    }
    rows_of_workers_are_rows_of_items(sent);
    same_rows_of_each(
        sent,
        |batches: Seq<RecordBatch>| all_rows(batches).to_multiset(),
        received,
        |batches: Seq<RecordBatch>| rows_of_items(batches, passing),
    );
    rows_of_lists(received, passing);
    let (all, all_received) = (scanned.flatten_alt(), received.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, passing);
    fewer_items_have_fewer_rows(all_received, all, passing);
    assert(rows_of_items(all, passing) =~= rows_of_items(all_received, passing));
    filtering_each_item_filters_all(all, rows_in(), passes);
    rows_of_workers_are_rows_of_batches(scanned);
}

/// Creates the filter on the worker that runs it.
fn keep_on_worker(query: IntegerEquals) -> (factory: VerifiedOperatorFactory<
    KeepRows,
>)
    ensures
        factory.creates(KeepRowsDefinition { query }),
{
    let create = move || -> (operator: KeepRows)
        ensures
            operator.invariant(),
            operator.definition() == (KeepRowsDefinition { query }),
            operator.history() == Seq::<Taken<RecordBatch, RecordBatch>>::empty(),
        { KeepRows::create(query) };
    VerifiedOperatorFactory::create_on_worker(create)
}

/// Reading all columns gives the rows as they are.
proof fn all_columns_are_read(query: IntegerEquals, table: Seq<Seq<Row>>, columns: Seq<usize>)
    requires
        accepts_table(query, table),
        columns == Seq::new(query.column_count as nat, |column: int| column as usize),
    ensures
        rows_with_columns(table, columns) == table_rows(table),
        forall|row: Row| #[trigger]
            rows_with_columns(table, columns).count(row) > 0 ==> query.accepts(row),
        forall|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> pick_columns(
                #[trigger] table[row_group][i],
                columns,
            ) == table[row_group][i],
{
    assert forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() implies pick_columns(
        #[trigger] table[row_group][i],
        columns,
    ) == table[row_group][i] by {
        assert(query.accepts(table[row_group][i]));
        assert(pick_columns(table[row_group][i], columns) =~= table[row_group][i]);
    }
    let rows = rows_with_columns(table, columns);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies query.accepts(row) by {
        scanned_rows_are_from_the_table(table, columns, row);
    }
    a_scan_is_a_projection(table, columns);
    every_row_is_accepted(query, table);
    assert forall|row: Row| #[trigger] table_rows(table).count(row) > 0 implies evaluate_each(
        read_columns(columns),
        row,
    ) == row by {
        assert(evaluate_each(read_columns(columns), row) =~= row);
    }
    all_columns_are_the_row(table_rows(table), read_columns(columns));
}

proof fn every_row_is_accepted(query: IntegerEquals, table: Seq<Seq<Row>>)
    requires
        accepts_table(query, table),
    ensures
        forall|row: Row| #[trigger] table_rows(table).count(row) > 0 ==> query.accepts(row),
    decreases table.len(),
{
    if table.len() > 0 {
        let others = table.drop_last();
        assert forall|row_group: int, i: int|
            0 <= row_group < others.len() && 0 <= i < others[row_group].len() implies query.accepts(
            #[trigger] others[row_group][i],
        ) by {
            assert(query.accepts(table[row_group][i]));
        }
        every_row_is_accepted(query, others);
        let last = table.last();
        assert forall|row: Row| #[trigger] table_rows(table).count(row) > 0 implies query.accepts(
            row,
        ) by {
            if last.to_multiset().count(row) > 0 {
                assert(last.contains(row));
                assert(query.accepts(table[table.len() - 1][last.index_of(row)]));
            } else {
                assert(table_rows(others).count(row) > 0);
            }
        }
    }
}

fn list_columns(column_count: usize) -> (columns: Vec<usize>)
    ensures
        columns@ == Seq::new(column_count as nat, |column: int| column as usize),
{
    let mut columns = Vec::new();
    for column in 0..column_count
        invariant
            columns@ == Seq::new(column as nat, |column: int| column as usize),
    {
        columns.push(column);
        assert(columns@ =~= Seq::new((column + 1) as nat, |column: int| column as usize));
    }
    columns
}

/// The chain that answers `query`.
pub fn scan_and_filter<T: Table>(query: IntegerEquals, table: &T) -> (answer: Chain<RecordBatch>)
    requires
        accepts_table(query, table.row_groups()),
        query.accepts_types(table.column_types()),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == query.expected_output(
                table_rows(table.row_groups()),
            ),
{
    let ghost row_groups = table.row_groups();
    let ghost all = table_rows(row_groups);
    let columns = list_columns(query.column_count);
    let equals = ScanCondition::new(query.column, CompareType::Equal, query.constant);
    let conditions = vec![equals];
    let ghost read = columns@;
    let ghost given = condition_expressions(conditions@);
    proof {
        all_columns_are_read(query, row_groups, read);
        a_scan_is_a_projection(row_groups, read);
        assert(given =~= query.conditions());
        assert(pick_columns(table.column_types(), read) =~= table.column_types());
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies {
            &&& has_columns(#[trigger] row_groups[row_group][i], read)
            &&& equals.can_compare(pick_columns(row_groups[row_group][i], read))
        } by {
            assert(query.accepts(row_groups[row_group][i]));
        }
    }
    let batches = table.scan(columns, conditions);
    let worker_count = batches.count_workers();
    let ghost definitions = Seq::new(worker_count as nat, |w: int| KeepRowsDefinition { query });
    let mut filters: Vec<VerifiedOperatorFactory<KeepRows>> = Vec::new();
    for worker in 0..worker_count
        invariant
            filters.len() == worker,
            definitions == Seq::new(worker_count as nat, |w: int| KeepRowsDefinition { query }),
            forall|w: int|
                0 <= w < filters.len() ==> (#[trigger] filters[w]).creates(definitions[w]),
    {
        filters.push(keep_on_worker(query));
    }
    let channels = batches.stealable_fifo();
    proof {
        assert forall|
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies OperatorDefinition::<
            RecordBatch,
            RecordBatch,
        >::accepts(&definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            rows_of_workers_are_rows_of_batches(sent);
            received_rows_were_scanned(sent, received, all, w, i);
            received_batches_have_types(sent, received, table.column_types());
        }
    }
    let answer = batches.chain(channels, filters, Ghost(definitions));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == query.expected_output(
            all,
        ) by {
            let (scanned, received) = choose|
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& scanned.len() == worker_count
                    &&& #[trigger] batches.can_send(scanned, true)
                    &&& #[trigger] channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(definitions, received, sent, true)
                };
            assert(arrives_at_any_worker(scanned, received, true));
            kept_rows_are_the_passing_rows(query, scanned, received, sent);
            assert(filter(all, given) == all.filter(passes_query(query)));
            filter_does_not_need_failing_rows(
                rows_of_workers(scanned),
                all,
                passes_query(query),
            );
        }
    }
    answer
}

} // verus!
