//! The chain for the rows that the plan sorts. A chain for each kind of sale and of return sends
//! the rows that are needed to the worker that has the ids of their item. That worker adds up
//! the details of each year and four ids, and sends a row for the ids that sold less in the
//! later year.

use super::answer_columns::answer_types;
use super::answers::{compared_rows_are_answers, find_year_before, is_answer};
use super::chain_lists::items_of_each_list_are_alike;
use super::chunk_chains::{
    are_chunks_of_kind, chunks_of_all_kinds_are_sent, dates_of, have_items_and_dates, items_of,
    scan_items_and_dates, send_rows_of_kind,
};
use super::chunk_rows::are_right;
use super::entries::EntryChunk;
use super::kit_rows::sends_exactly;
use super::plan_parts::{compared_rows, details_of_plan};
use super::plan_tables::{
    accepts_all, columns_of_kind, details_are_those_of_plan, items_and_dates_can_be_read,
    kind_can_be_read, rows_of_table, table_number, tables_of_plan, tables_of_plan_are_read,
};
use super::plan_values::{PlanValues, query_of, steps_are_one};
use super::routed_rows::{
    have_all_wanted, read_tables_are_typed, table_of_kind, workers_send_each_answer_once,
};
use super::sources::{Query, all_details_have_year_and_ids, details_of};
use super::sum_details::{
    SumDetails, is_answer_of_chunks, sum_details_is_proved, sum_details_with_tables, sums_details,
};
use super::tables::are_tables_of;
use crate::{accepts_constant_types, accepts_constants, accepts_row, accepts_table_types};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, return_to_worker_mpsc};
use parquet_engine::ParquetTable;
use sql_semantics::facts::arrivals::a_list_is_part_of_all;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, have_types, operator_can_send,
    operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{Channels, WorkerIdOutputSpec, arrives_at_its_worker};
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, UnarySpec, all_rows};
use sql_semantics::pipeline::sources::an_array_has_its_items;
use sql_semantics::query::{rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    an_array_has_its_items,
};

/// Whether pivot knows of the twelve tables what it knows of the tables of the plan.
pub open spec fn are_tables_of_plan(tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& tables.len() == 12
    &&& forall|t: int|
        0 <= t < 12 ==> accepts_table_types(t, (#[trigger] tables[t]).column_types())
            && accepts_all(t, tables[t].rows_by_row_group())
}

/// The rows of each row group of each table.
pub open spec fn row_groups_of(tables: Seq<Arc<ParquetTable>>) -> Seq<Seq<Seq<Row>>> {
    tables.map_values(|table: Arc<ParquetTable>| table.rows_by_row_group())
}

/// What the query asks for, of the tables of the plan.
pub open spec fn query_of_plan(constants: Row, tables: Seq<Arc<ParquetTable>>, worker_count: int) -> Query {
    query_of(
        constants,
        items_of(tables[1].rows_by_row_group()),
        dates_of(tables[2].rows_by_row_group()),
        worker_count,
    )
}

/// The chain that sends the rows of one kind that are needed.
fn send_kind(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    values: &PlanValues,
    kind: usize,
    number: usize,
    columns: Vec<usize>,
    Ghost(constants): Ghost<Row>,
) -> (chunks: BoxedChain<EntryChunk>)
    requires
        are_tables_of_plan(tables@),
        kind < 6,
        number == table_number(kind as int),
        columns@ == columns_of_kind(kind as int),
        values.is_right(constants),
    ensures
        chunks.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<EntryChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) ==> are_chunks_of_kind(
                sent,
                kind as int,
                query_of_plan(constants, tables@, worker_count(*dispatcher) as int).wanted,
                rows_of_table(row_groups_of(tables@), kind as int),
                is_finished,
            ),
{
    proof {
        assert(accepts_table_types(1, tables@[1].column_types()));
        assert(accepts_table_types(2, tables@[2].column_types()));
        let number = number as int;
        assert(accepts_table_types(number, tables@[number].column_types()));
        kind_can_be_read(
            kind as int,
            tables@[number].column_types(),
            tables@[number].rows_by_row_group(),
        );
        items_and_dates_can_be_read(&*tables@[1], &*tables@[2]);
    }
    send_rows_of_kind(
        dispatcher,
        &tables[number],
        columns,
        &tables[1],
        &tables[2],
        values,
        kind,
        Ghost(constants),
    )
}

/// What the operator of each worker does that adds up.
spec fn adding_up(query: Query, is_answerable: bool, worker_count: nat) -> Seq<
    OperatorDefinition<EntryChunk, RecordBatch>,
> {
    Seq::new(worker_count, |w: int| sums_details(query, is_answerable))
}

/// The rows that the workers send when they are finished are the rows that the plan sorts.
proof fn workers_send_the_compared_rows(
    tables: Seq<Arc<ParquetTable>>,
    constants: Row,
    chunks: Seq<Seq<EntryChunk>>,
    received: Seq<Seq<EntryChunk>>,
    sent: Seq<Seq<RecordBatch>>,
)
    requires
        are_tables_of_plan(tables),
        tables[5] == tables[1],
        tables[9] == tables[1],
        tables[6] == tables[2],
        tables[10] == tables[2],
        accepts_constants(constants),
        sent.len() > 0,
        have_all_wanted(
            chunks.flatten_alt(),
            query_of_plan(constants, tables, sent.len() as int).wanted,
            tables_of_plan(row_groups_of(tables)),
        ),
        arrives_at_its_worker(chunks, received, true),
        operators_can_send(
            adding_up(
                query_of_plan(constants, tables, sent.len() as int),
                steps_are_one(constants),
                sent.len(),
            ),
            received,
            sent,
            true,
        ),
    ensures
        rows_of_workers(sent) == compared_rows(rows_of_tables(tables), constants),
{
    let worker_count = sent.len() as int;
    let query = query_of_plan(constants, tables, worker_count);
    let row_groups = row_groups_of(tables);
    let plan_tables = tables_of_plan(row_groups);
    let all_tables = rows_of_tables(tables);
    let details = details_of(query, plan_tables);
    let expected = compared_rows(all_tables, constants);
    let definitions = adding_up(query, steps_are_one(constants), sent.len());
    assert(accepts_all(1, tables[1].rows_by_row_group()));
    assert(accepts_all(2, tables[2].rows_by_row_group()));
    assert(accepts_table_types(1, tables[1].column_types()));
    assert(accepts_table_types(2, tables[2].column_types()));
    items_and_dates_can_be_read(&*tables[1], &*tables[2]);
    assert forall|kind: int| 0 <= kind < 6 implies accepts_all(
        table_number(kind),
        #[trigger] row_groups[table_number(kind)],
    ) by {
        assert(accepts_all(table_number(kind), tables[table_number(kind)].rows_by_row_group()));
    }
    tables_of_plan_are_read(row_groups);
    assert forall|t: int| 0 <= t < 12 implies #[trigger] all_tables[t] == table_rows(
        row_groups[t],
    ) by {}
    details_are_those_of_plan(row_groups, all_tables, constants, worker_count);
    assert(details == details_of_plan(all_tables, constants));
    read_tables_are_typed(query, plan_tables);
    all_details_have_year_and_ids(query, plan_tables);
    assert forall|w: int| 0 <= w < sent.len() implies steps_are_one(constants)
        && is_answer_of_chunks(all_rows(#[trigger] sent[w]).to_multiset(), query, received[w]) by {
        assert(operator_can_send(definitions[w], received[w], sent[w], true));
    }
    assert(steps_are_one(constants)) by {
        assert(operator_can_send(definitions[0], received[0], sent[0], true));
    }
    assert forall|row: Row| rows_of_workers(sent).count(row) == expected.count(row) by {
        workers_send_each_answer_once(query, plan_tables, chunks, received, sent, row);
        compared_rows_are_answers(details, constants[1], constants[10], row);
    }
    assert(rows_of_workers(sent) =~= expected);
}

/// The chain that sends the rows that the plan sorts.
pub fn send_compared_rows(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (compared: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
        tables[5] == tables[1],
        tables[9] == tables[1],
        tables[6] == tables[2],
        tables[10] == tables[2],
    ensures
        sends_exactly(
            compared,
            compared_rows(rows_of_tables(tables@), constants.rows()[0]),
            answer_types(),
        ),
{
    let ghost row = constants.rows()[0];
    let worker_count = dispatcher.worker_count();
    let ghost query = query_of_plan(row, tables@, worker_count as int);
    let ghost wanted = query.wanted;
    let ghost plan_tables = tables_of_plan(row_groups_of(tables@));
    let values = PlanValues::read(constants);
    let catalog_sales = send_kind(dispatcher, tables, &values, 0, 0, vec![15, 0, 17, 18, 23], Ghost(row));
    let store_sales = send_kind(dispatcher, tables, &values, 1, 4, vec![2, 0, 9, 10, 15], Ghost(row));
    let web_sales = send_kind(dispatcher, tables, &values, 2, 8, vec![3, 0, 17, 18, 23], Ghost(row));
    let catalog_returns = send_kind(dispatcher, tables, &values, 3, 3, vec![16, 2, 17, 18], Ghost(row));
    let store_returns = send_kind(dispatcher, tables, &values, 4, 7, vec![9, 2, 10, 11], Ghost(row));
    let web_returns = send_kind(dispatcher, tables, &values, 5, 11, vec![13, 2, 14, 15], Ghost(row));
    let ghost chains = seq![
        catalog_sales,
        store_sales,
        web_sales,
        catalog_returns,
        store_returns,
        web_returns,
    ];
    let others = [store_sales, web_sales, catalog_returns, store_returns, web_returns];
    let chunks = catalog_sales.union_all(others).boxed();
    proof {
        assert(chains_of(catalog_sales, others) =~= chains);
        assert forall|sent: Seq<Seq<EntryChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) implies sent.len() == worker_count && are_right(
            sent.flatten_alt(),
            wanted,
        ) && (is_finished ==> have_all_wanted(sent.flatten_alt(), wanted, plan_tables)) by {
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<EntryChunk>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, is_finished)
                    &&& sent.len() == catalog_sales.worker_count()
                    &&& sent_on.subset_of(from_chains)
                    &&& is_finished ==> sent_on == from_chains
                };
            assert forall|kind: int| 0 <= kind < 6 implies are_chunks_of_kind(
                #[trigger] sent_by_chain[kind],
                kind,
                wanted,
                table_of_kind(plan_tables, kind),
                is_finished,
            ) by {
                assert(chains[kind].can_send(sent_by_chain[kind], is_finished));
                assert(table_of_kind(plan_tables, kind) == rows_of_table(
                    row_groups_of(tables@),
                    kind,
                ));
            }
            chunks_of_all_kinds_are_sent(sent, sent_by_chain, wanted, plan_tables, is_finished);
        }
    }
    proof {
        assert(accepts_table_types(1, tables@[1].column_types()));
        assert(accepts_table_types(2, tables@[2].column_types()));
        items_and_dates_can_be_read(&*tables@[1], &*tables@[2]);
    }
    let table_batches = scan_items_and_dates(dispatcher, &tables[1], &tables[2]);
    let ghost definitions = adding_up(query, steps_are_one(row), worker_count as nat);
    let ghost definitions_after = |items: Seq<RecordBatch>| definitions;
    let mut create = Vec::new();
    for worker in 0..worker_count
        invariant
            values.is_right(row),
            query == query_of_plan(row, tables@, worker_count as int),
            create.len() == worker,
            forall|all: AllSent<RecordBatch>, w: int|
                are_tables_of(all@, query.wanted.items, query.wanted.dates) && 0 <= w
                    < create.len() ==> #[trigger] creates_after(
                    create[w],
                    all,
                    sums_details(query, steps_are_one(row)),
                ),
    {
        create.push(sum_details_with_tables(values.copy(Ghost(row)), Ghost(query), Ghost(row)));
    }
    let channels = return_to_worker_mpsc(worker_count);
    proof {
        assert forall|all: AllSent<RecordBatch>, w: int|
            can_be_all_sent(table_batches, all@) && 0 <= w
                < create.len() implies #[trigger] creates_after(
            create[w],
            all,
            definitions_after(all@)[w],
        ) by {}
        assert forall|sent: Seq<Seq<EntryChunk>>, w: int, i: int|
            sent.len() == worker_count && chunks.can_send(sent, false) && 0 <= w < sent.len() && 0
                <= i < sent[w].len() implies channels.can_carry(#[trigger] sent[w][i]) by {
            a_list_is_part_of_all(sent, w, i);
            let all = sent.flatten_alt();
            assert(all[all.index_of(sent[w][i])].is_right(wanted));
        }
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<EntryChunk>>,
            received: Seq<Seq<EntryChunk>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(table_batches, all) && sent.len() == worker_count
                && chunks.can_send(sent, false) && #[trigger] channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_its_worker(sent, received, false));
            let chunk = received[w][i];
            assert(received[w].to_multiset().contains(chunk));
            let all_sent = sent.flatten_alt();
            assert(all_sent.to_multiset().contains(chunk));
            assert(all_sent[all_sent.index_of(chunk)].is_right(wanted));
        }
        sum_details_is_proved();
    }
    let sums = chain_after(chunks, table_batches, channels, create, Ghost(definitions_after));
    let compared = RecordBatchOperatorSpec::from_spec(sums);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            compared.can_send(sent, is_finished) implies have_types(sent, answer_types()) by {
            assert(sums.can_send(sent, is_finished));
            assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).column_types() == answer_types() by {
                if is_before_start(sent, is_finished) {
                    a_list_is_part_of_all(sent, w, i);
                } else {
                    let (all, chunks_sent, received) = choose|
                        all: Seq<RecordBatch>,
                        chunks_sent: Seq<Seq<EntryChunk>>,
                        received: Seq<Seq<EntryChunk>>,
                    |
                        {
                            &&& #[trigger] can_be_all_sent(table_batches, all)
                            &&& chunks_sent.len() == worker_count
                            &&& #[trigger] chunks.can_send(chunks_sent, is_finished)
                            &&& #[trigger] channels.can_deliver(chunks_sent, received, is_finished)
                            &&& operators_can_send(
                                definitions_after(all),
                                received,
                                sent,
                                is_finished,
                            )
                        };
                    assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
                }
            }
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            compared.can_send(sent, true) implies rows_of_workers(sent) == compared_rows(
            rows_of_tables(tables@),
            row,
        ) by {
            assert(sums.can_send(sent, true));
            let (all, chunks_sent, received) = choose|
                all: Seq<RecordBatch>,
                chunks_sent: Seq<Seq<EntryChunk>>,
                received: Seq<Seq<EntryChunk>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(table_batches, all)
                    &&& chunks_sent.len() == worker_count
                    &&& #[trigger] chunks.can_send(chunks_sent, true)
                    &&& #[trigger] channels.can_deliver(chunks_sent, received, true)
                    &&& operators_can_send(definitions_after(all), received, sent, true)
                };
            assert(arrives_at_its_worker(chunks_sent, received, true));
            assert(sent.len() == worker_count);
            workers_send_the_compared_rows(tables@, row, chunks_sent, received, sent);
        }
    }
    compared
}

} // verus!
