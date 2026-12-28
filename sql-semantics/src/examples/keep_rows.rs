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
    a_scan_is_a_projection, rows_with_columns, scanned_rows_are_from_the_table,
};
#[cfg(verus_only)]
use crate::facts::arrivals::{
    received_batches_have_types, rows_in, rows_of_one, rows_of_two_lists,
    rows_of_workers_are_rows_of_batches, rows_of_workers_are_rows_of_items,
    taking_in_and_sending_goes_on,
};
#[cfg(verus_only)]
use crate::facts::projected_rows::all_columns_are_the_row;
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, passing_positions_select_filter,
    rows_at, rows_of_items, rows_of_lists, same_rows_of_each,
};
#[cfg(verus_only)]
use crate::facts::table_rows::each_row_is_in_a_row_group;
#[cfg(verus_only)]
use crate::facts::whole_columns::{projection_reads_whole_columns, whole_columns_have_their_types};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::{has_columns, pick_columns};
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    Chain, definitions_of, operator_can_send, operators_can_send, sends_types, worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::channels::{Channels, arrives_at_any_worker};
#[cfg(verus_only)]
use crate::pipeline::column_value::is_null_or;
#[cfg(verus_only)]
use crate::pipeline::operator;
use crate::pipeline::operator::Taken;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, all_rows, builds, is_proved, items_sent,
    items_taken, sent_between,
};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::query::{rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
use crate::scan::predicate::create_predicate;
#[cfg(verus_only)]
use crate::scan::predicate::{ScanPredicate, conditions_of};
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
#[cfg(verus_only)]
use crate::sql::value::Row;
use crate::sql::value::Rows;
use arrow_array::RecordBatch;
use dispatch::{
    Built, DataFlowDispatcher, OperatorBuildContext, OperatorIO, Projection, Sender, Unary,
    UnaryFactory, UnaryResult, stealable_fifo,
};
#[cfg(verus_only)]
use parquet_engine::ScanEqualityPredicate;
use parquet_engine::{
    ParquetTable, PushedPredicate, equality_predicates, table_input_with_filter_and_eq_predicates,
};
use planner::types::Type;
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn passes_query(query: IntegerEquals) -> spec_fn(Row) -> bool {
    |row: Row| passes_all(query.conditions(), row)
}

/// Sends the rows that pass the condition of `query`.
pub open spec fn keeps_rows(query: IntegerEquals) -> OperatorDefinition<RecordBatch, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& query.accepts_types(item.column_types())
                &&& forall|i: int|
                    0 <= i < item.rows().len() ==> query.accepts(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool|
            all_rows(items_sent(history)).to_multiset() == rows_of_items(
                items_taken(history),
                passing_rows_in(passes_query(query)),
            ),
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
            operator.definition() == keeps_rows(query),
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

#[cfg(verus_only)]
impl operator::UnarySpecImpl<RecordBatch, RecordBatch> for KeepRows {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        keeps_rows(self.query)
    }

    closed spec fn invariant(&self) -> bool {
        (keeps_rows(self.query).allows)(self.history@, true)
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, RecordBatch> for KeepRows {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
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
}

/// Creates the filter on the worker that runs it.
pub struct KeepRowsFactory {
    pub query: IntegerEquals,
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<RecordBatch, RecordBatch> for KeepRowsFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        keeps_rows(self.query)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RecordBatch, RecordBatch> for KeepRowsFactory {
    type Unary = KeepRows;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<KeepRows> {
        Built::new(KeepRows::create(self.query))
    }
}

pub proof fn keep_rows_is_proved()
    ensures
        is_proved::<RecordBatch, RecordBatch, KeepRows>(),
{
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
            Seq::new(received.len(), |w: int| keeps_rows(query)),
            received,
            sent,
            true,
        ),
    ensures
        rows_of_workers(sent) == rows_of_workers(scanned).filter(passes_query(query)),
{
    let passes = passes_query(query);
    let passing = passing_rows_in(passes);
    let definitions = Seq::new(received.len(), |w: int| keeps_rows(query));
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

/// Reading all columns gives the rows as they are.
proof fn all_columns_are_read(query: IntegerEquals, rows: Rows, columns: Seq<usize>)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> query.accepts(row),
        columns == Seq::new(query.column_count as nat, |column: int| column as usize),
    ensures
        project(rows, read_columns(columns)) == rows,
{
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies evaluate_each(
        read_columns(columns),
        row,
    ) == row by {
        assert(evaluate_each(read_columns(columns), row) =~= row);
    }
    all_columns_are_the_row(rows, read_columns(columns));
}

/// The rows that pass are all among those that a scan with `predicates` has to return.
pub proof fn passing_rows_are_needed(
    condition: Expression,
    all: Rows,
    left: Rows,
    predicates: Seq<PushedPredicate>,
    equal: Seq<ScanEqualityPredicate>,
)
    requires
        forall|i: int|
            0 <= i < predicates.len() ==> (#[trigger] predicates[i]).condition()
                == condition,
        forall|i: int|
            0 <= i < equal.len() ==> conditions_of(predicates).contains(
                (#[trigger] equal[i]).condition(),
            ),
        filter(all, conditions_of(predicates)).subset_of(left),
    ensures
        filter(all, seq![condition]).subset_of(filter(left, conditions_of(equal))),
{
    let conditions = seq![condition];
    let passing = filter(all, conditions);
    assert(conditions[0] == condition);
    assert forall|row: Row| #[trigger] passing.count(row) <= filter(
        left,
        conditions_of(equal),
    ).count(row) by {
        if passes_all(conditions, row) {
            assert(passes_all(conditions_of(predicates), row));
            assert(filter(all, conditions_of(predicates)).count(row) <= left.count(row));
            assert forall|i: int| 0 <= i < equal.len() implies conditions_of(equal)[i]
                == condition by {
                let given = conditions_of(predicates);
                assert(given.contains(equal[i].condition()));
                assert(given[given.index_of(equal[i].condition())] == equal[i].condition());
            }
            assert(passes_all(conditions_of(equal), row));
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

/// Adds the filter of `query` to a chain that sends rows of `all`, and leaves out none that passes.
pub fn filter_rows(
    batches: BoxedChain<RecordBatch>,
    query: IntegerEquals,
    Ghost(types): Ghost<Seq<Type>>,
    Ghost(all): Ghost<Rows>,
) -> (answer: BoxedChain<RecordBatch>)
    requires
        sends_types(batches, types),
        query.accepts_types(types),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> query.accepts(row),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) ==> {
                &&& rows_of_workers(sent).subset_of(all)
                &&& is_finished ==> filter(all, query.conditions()).subset_of(rows_of_workers(sent))
            },
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == filter(
                all,
                query.conditions(),
            ),
{
    let worker_count = batches.dispatcher().worker_count();
    let ghost definitions = Seq::new(worker_count as nat, |w: int| keeps_rows(query));
    let mut filters: Vec<KeepRowsFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            filters.len() == worker,
            definitions == Seq::new(worker_count as nat, |w: int| keeps_rows(query)),
            forall|w: int|
                0 <= w < filters.len() ==> builds(#[trigger] filters[w], definitions[w]),
    {
        filters.push(KeepRowsFactory { query });
    }
    let channels = stealable_fifo(batches.dispatcher().topology());
    proof {
        assert forall|
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (definitions[w].accepts)(
                    received[w].take(i),
                    #[trigger] received[w][i],
                ) by {
            assert(arrives_at_any_worker(sent, received, false));
            rows_of_workers_are_rows_of_batches(sent);
            received_rows_were_scanned(sent, received, all, w, i);
            received_batches_have_types(sent, received, types);
        }
    }
    proof {
        keep_rows_is_proved();
        assert(definitions_of(filters@) =~= definitions);
    }
    let answer = batches.chain(channels, filters).boxed();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == filter(
            all,
            query.conditions(),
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
            assert(filter(all, query.conditions()) == all.filter(passes_query(query)));
            filter_does_not_need_failing_rows(
                rows_of_workers(scanned),
                all,
                passes_query(query),
            );
        }
    }
    answer
}

/// The chain that answers `query`.
pub fn scan_and_filter(
    dispatcher: &DataFlowDispatcher,
    query: IntegerEquals,
    table: &Arc<ParquetTable>,
) -> (answer: BoxedChain<RecordBatch>)
    requires
        accepts_table(query, table.rows_by_row_group()),
        query.accepts_types(table.column_types()),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == query.expected_output(
                table_rows(table.rows_by_row_group()),
            ),
{
    let ghost all = table_rows(table.rows_by_row_group());
    let columns = list_columns(query.column_count);
    let ghost read = columns@;
    let mut predicates: Vec<PushedPredicate> = Vec::new();
    if let Some(equals) = create_predicate(
        table,
        query.column,
        CompareType::Equal,
        query.constant,
    ) {
        predicates.push(equals);
    }
    let pruned = Arc::new(table.prune_row_groups(&predicates));
    let equal = Arc::new(equality_predicates(&predicates));
    let ghost left = table_rows(pruned.rows_by_row_group());
    let ghost needed = filter(left, conditions_of(equal@));
    proof {
        each_row_is_in_a_row_group(table.rows_by_row_group(), |row: Row| query.accepts(row));
        assert forall|row: Row| #[trigger] left.count(row) > 0 implies query.accepts(row) by {
            assert(all.count(row) > 0);
        }
        all_columns_are_read(query, left, read);
        all_columns_are_read(query, needed, read);
        passing_rows_are_needed(query.conditions()[0], all, left, predicates@, equal@);
        assert(query.conditions() =~= seq![query.conditions()[0]]);
        assert(pick_columns(table.column_types(), read) =~= table.column_types());
    }
    let projection = Projection { column_indices: columns, extracts: Vec::new() };
    proof {
        projection_reads_whole_columns(&projection);
        whole_columns_have_their_types(read, table.column_types());
    }
    let batches = table_input_with_filter_and_eq_predicates(
        dispatcher,
        &pruned,
        projection,
        false,  // add_row_group_metadata
        None,
        None,
        equal,
    ).into_spec();
    filter_rows(batches, query, Ghost(table.column_types()), Ghost(all))
}

} // verus!
