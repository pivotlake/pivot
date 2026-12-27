//! The chain that runs in place of the plan in `pivot_plan`.

#[cfg(verus_only)]
use super::super::partial_results::{is_for_its_worker, merged_results_are_the_groups};
use super::super::time_range::TimeRange;
use super::count_on_all_workers::count_on_all_workers;
#[cfg(verus_only)]
use super::count_on_all_workers::{
    are_partial_counts_of, is_log_table, plan_counts_the_rows_in_range, received_counts_are_right,
    rows_in_range,
};
use super::count_services::MergeCounts;
#[cfg(verus_only)]
use super::count_services::{MergeCountsDefinition, PartialCounts, rows_counted};
#[cfg(verus_only)]
use super::count_table::{by_service, count_star, worker_of_group};
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constants, accepts_functions, accepts_row, plan_output, table_count,
};
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
use crate::pipeline::batch::{Batch, Microseconds};
#[cfg(verus_only)]
use crate::pipeline::batch::{ColumnValue, is_null_or};
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{
    ReturnsToWorker, arrives_at_its_worker, operator_can_send, operators_can_send,
};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{OperatorDefinition, all_rows};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{Taken, VerifiedOperator};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers};
#[cfg(not(verus_only))]
use crate::scan::parquet_scan::ParquetScan;
use crate::scan::scan_operators::Table;
#[cfg(verus_only)]
use crate::sql::aggregate::aggregate;
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan::<ParquetScan>,
};

verus! {

/// What the merging operator of each worker does.
spec fn merging(worker_count: nat) -> Seq<MergeCountsDefinition> {
    Seq::new(worker_count, |w: int| MergeCountsDefinition { worker_count: worker_count as int })
}

/// The merged counts are those of all rows.
proof fn merged_counts_are_the_answer<B: Batch>(
    rows: Rows,
    counts: Seq<Seq<PartialCounts>>,
    received: Seq<Seq<PartialCounts>>,
    answer: Seq<Seq<B>>,
)
    requires
        are_partial_counts_of(counts, rows, counts.len() as int, true),
        arrives_at_its_worker(counts, received, true),
        operators_can_send(merging(counts.len()), received, answer, true),
    ensures
        rows_of_workers(answer) == aggregate(rows, by_service(), count_star()),
{
    let worker_count = counts.len() as int;
    assert forall|w: int, i: int| 0 <= w < counts.len() && 0 <= i < counts[w].len() implies {
        &&& 0 <= (#[trigger] counts[w][i]).worker() < worker_count
        &&& is_for_its_worker(
            counts[w][i],
            rows_counted(),
            worker_of_group(worker_count),
            by_service(),
        )
    } by {
        assert(counts[w][i].is_right(worker_count));
    }
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == aggregate(
        rows_of_items(received[w], rows_counted()),
        by_service(),
        count_star(),
    ) by {
        let definition = merging(counts.len())[w];
        assert(operator_can_send(definition, received[w], answer[w], true));
    }
    merged_results_are_the_groups(
        counts,
        received,
        answer,
        rows_counted(),
        worker_of_group(worker_count),
        by_service(),
        count_star(),
    );
}

/// Creates the operator that merges counts, on the worker that runs it.
fn merge_on_worker<B: Batch + 'static>(worker_count: Ghost<int>) -> (factory:
    VerifiedOperatorFactory<MergeCounts<B>>)
    ensures
        factory.creates(MergeCountsDefinition { worker_count: worker_count@ }),
{
    let create = move |allocator: SlabAllocator| -> (operator: MergeCounts<B>)
        ensures
            operator.invariant(),
            operator.definition() == (MergeCountsDefinition { worker_count: worker_count@ }),
            operator.history() == Seq::<Taken<PartialCounts, B>>::empty(),
        { MergeCounts::create(allocator, worker_count) };
    VerifiedOperatorFactory::create_on_worker(create)
}

/// Returns the rows that the plan returns.
pub fn answer_plan<T: Table>(
    constants: &T::Batch,
    tables: &[T],
    functions: &[PivotFunction],
) -> (answer: Chain<T::Batch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_functions(functions@),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].row_groups().len() && 0
                <= row < tables[table].row_groups()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].row_groups()[row_group][row],
            ),
    ensures
        forall|sent: Seq<Seq<T::Batch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    let table = &tables[0];
    let ghost row_groups = table.row_groups();
    let start = constants.read_column::<Microseconds>(0).read(0).unwrap();
    let end = constants.read_column::<Microseconds>(1).read(0).unwrap();
    let range = TimeRange { start, end };
    let ghost rows = rows_in_range(row_groups, range);
    proof {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies {
            &&& (#[trigger] row_groups[row_group][i]).len() == 3
            &&& is_null_or::<Microseconds>(row_groups[row_group][i], 2)
            &&& is_null_or::<&[u8]>(row_groups[row_group][i], 1)
        } by {
            assert(accepts_row(0, row_groups[row_group][i]));
        }
        plan_counts_the_rows_in_range(row_groups, range);
    }
    let worker_count = table.count_workers();
    let counts = count_on_all_workers(table, range, worker_count);
    let ghost definitions = merging(worker_count as nat);
    let mut mergers: Vec<VerifiedOperatorFactory<MergeCounts<T::Batch>>> = Vec::new();
    for worker in 0..worker_count
        invariant
            mergers.len() == worker,
            definitions == merging(worker_count as nat),
            forall|w: int|
                0 <= w < mergers.len() ==> (#[trigger] mergers[w]).creates(definitions[w]),
    {
        mergers.push(merge_on_worker(Ghost(worker_count as int)));
    }
    let channels = counts.return_to_worker();
    proof {
        assert forall|
            sent: Seq<Seq<PartialCounts>>,
            received: Seq<Seq<PartialCounts>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && counts.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies OperatorDefinition::<
            PartialCounts,
            T::Batch,
        >::accepts(&definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_its_worker(sent, received, false));
            received_counts_are_right(sent, received, rows, worker_count as int, w, i);
        }
    }
    let answer = counts.chain(channels, mergers, Ghost(definitions));
    proof {
        assert forall|sent: Seq<Seq<T::Batch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == plan_output(
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
        ) by {
            let (counted, received) = choose|
                counted: Seq<Seq<PartialCounts>>,
                received: Seq<Seq<PartialCounts>>,
            |
                {
                    &&& counted.len() == worker_count
                    &&& #[trigger] counts.can_send(counted, true)
                    &&& #[trigger] channels.can_deliver(counted, received, true)
                    &&& operators_can_send(definitions, received, sent, true)
                };
            assert(arrives_at_its_worker(counted, received, true));
            merged_counts_are_the_answer(rows, counted, received, sent);
        }
    }
    answer
}

} // verus!
