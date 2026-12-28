//! The chain that runs in place of the plan in `pivot_plan`.

#[cfg(verus_only)]
use super::super::partial_results::received_rows_were_scanned;
#[cfg(verus_only)]
use super::super::scan_table::rows_with_columns;
use super::super::scan_table::scan_table;
use super::super::time_range::TimeRange;
#[cfg(verus_only)]
use super::keep_services::{KeepServices, keeps_services, services_in};
#[cfg(verus_only)]
use super::log_rows::{
    by_service, count_star, has_log_types, is_log_row, is_log_table, log_row_types, only_service,
    plan_counts_the_rows_in_range, rows_in_range, scanned_columns, scanned_rows_are_log_rows,
};
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_output, table_count,
};
use crate::examples::log_counts::keep_services::KeepServicesFactory;
#[cfg(verus_only)]
use crate::examples::log_counts::keep_services::keep_services_is_proved;
#[cfg(verus_only)]
use crate::facts::aggregated_values::one_right_value_makes_one_right_output;
#[cfg(verus_only)]
use crate::facts::arrivals::{
    received_batches_have_types, rows_in, rows_of_workers_are_rows_of_items,
};
#[cfg(verus_only)]
use crate::facts::group_bags::projected_rows_have_the_same_counts;
#[cfg(verus_only)]
use crate::facts::projected_rows::{
    fewer_rows_have_fewer_projected, projected_row_has_a_source, projecting_each_item_projects_all,
};
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::pick_columns;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    Chain, definitions_of, have_types, operator_can_send, operators_can_send, sends_types,
    worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::channels::{Channels, arrives_at_any_worker};
use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, is_null_or};
use crate::pipeline::group_by::keys::create_row_key_schema;
#[cfg(verus_only)]
use crate::pipeline::group_by::values::compiled_keeps_its_functions;
#[cfg(verus_only)]
use crate::pipeline::group_by::{can_be_grouped, grouping_of, promises_of_types};
#[cfg(verus_only)]
use crate::pipeline::operator::{OperatorDefinition, Taken, all_rows, builds};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::sql::aggregate::{aggregate, evaluate_group_key};
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, project, read_columns};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::NoSeenMask;
use dispatch::{
    AggregationKind, AggregationSlot, Compiled, CountSlot, DataFlowDispatcher,
    RecordBatchOperatorSpec, RowKeyExtractor, stealable_fifo,
};
use parquet_engine::ParquetTable;
use planner::types::{Type, physical_arrow_type};
use std::sync::Arc;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan,
};

verus! {

broadcast use {
    promises_of_types,
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
};

/// The services of the log rows in `range`.
spec fn services_in_range(table: Seq<Seq<Row>>, range: TimeRange) -> Rows {
    project(rows_in_range(table, range), only_service())
}

/// What the workers send are services of rows in the range, and all of them in the end.
proof fn kept_services_are_in_range(
    table: Seq<Seq<Row>>,
    range: TimeRange,
    scanned: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<RecordBatch>>,
    is_finished: bool,
)
    requires
        arrives_at_any_worker(scanned, received, is_finished),
        ({
            let all = rows_of_items(scanned.flatten_alt(), rows_in());
            &&& all.subset_of(rows_with_columns(table, scanned_columns()))
            &&& is_finished ==> all == rows_with_columns(table, scanned_columns())
        }),
        operators_can_send(
            Seq::new(received.len(), |w: int| keeps_services(range)),
            received,
            sent,
            is_finished,
        ),
    ensures
        rows_of_workers(sent).subset_of(services_in_range(table, range)),
        is_finished ==> rows_of_workers(sent) == services_in_range(table, range),
{
    let services = services_in(range);
    let passes = |row: Row| range.contains_row(row);
    let passing = |batch: RecordBatch| rows_in()(batch).filter(passes);
    let definitions = Seq::new(received.len(), |w: int| keeps_services(range));
    let all_received = received.flatten_alt();
    assert forall|w: int| 0 <= w < sent.len() implies all_rows(#[trigger] sent[w]).to_multiset()
        == rows_of_items(received[w], services) by {
        assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
    }
    rows_of_workers_are_rows_of_items(sent);
    same_rows_of_each(
        sent,
        |batches: Seq<RecordBatch>| all_rows(batches).to_multiset(),
        received,
        |batches: Seq<RecordBatch>| rows_of_items(batches, services),
    );
    rows_of_lists(received, services);
    assert(services =~= |batch: RecordBatch| project(passing(batch), only_service()));
    projecting_each_item_projects_all(all_received, passing, only_service());
    assert(passing =~= |batch: RecordBatch| rows_in()(batch).filter(passes));
    filtering_each_item_filters_all(all_received, rows_in(), passes);
    fewer_items_have_fewer_rows(all_received, scanned.flatten_alt(), rows_in());
    let kept = rows_of_items(all_received, rows_in()).filter(passes);
    if is_finished {
        fewer_items_have_fewer_rows(scanned.flatten_alt(), all_received, rows_in());
        assert(rows_of_items(all_received, rows_in()) =~= rows_with_columns(
            table,
            scanned_columns(),
        ));
    }
    fewer_rows_have_fewer_projected(kept, rows_in_range(table, range), only_service());
}

/// A service in the range is a text or NULL.
proof fn a_service_is_a_text(table: Seq<Seq<Row>>, range: TimeRange, service: Row)
    requires
        is_log_table(table),
        services_in_range(table, range).count(service) > 0,
    ensures
        is_null_or::<&[u8]>(service, 0),
{
    projected_row_has_a_source(rows_in_range(table, range), only_service(), service);
    let row = choose|row: Row| #[trigger]
        rows_in_range(table, range).count(row) > 0 && evaluate_each(only_service(), row)
            == service;
    scanned_rows_are_log_rows(table);
    assert(rows_with_columns(table, scanned_columns()).count(row) > 0);
    assert(is_log_row(row));
    assert(service =~= seq![row[1]]);
}

/// Counting the services is the same as counting the rows by their service.
proof fn services_are_counted_like_rows(rows: Rows, key: Seq<usize>)
    requires
        key == seq![0usize],
    ensures
        aggregate(project(rows, only_service()), read_columns(key), count_star())
            == aggregate(rows, by_service(), count_star()),
{
    let groups = read_columns(key);
    assert forall|row: Row| #[trigger] evaluate_group_key(by_service(), row) == evaluate_group_key(
        groups,
        evaluate_each(only_service(), row),
    ) by {
        assert(evaluate_each(only_service(), row) =~= seq![row[1]]);
        assert(evaluate_group_key(by_service(), row) =~= seq![row[1]]);
        assert(evaluate_group_key(groups, seq![row[1]]) =~= seq![row[1]]);
    }
    projected_rows_have_the_same_counts(rows, only_service(), by_service(), groups);
}

/// Reads the services of the log rows in `range`.
fn read_services(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    range: TimeRange,
) -> (services: BoxedChain<RecordBatch>)
    requires
        is_log_table(table.rows_by_row_group()),
        has_log_types(table.column_types()),
    ensures
        services.worker_count() == worker_count(*dispatcher),
        sends_types(services, seq![Type::Utf8]),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool|
            sent.len() == services.worker_count() && #[trigger] services.can_send(sent, is_finished)
                ==> {
                &&& rows_of_workers(sent).subset_of(services_in_range(table.rows_by_row_group(), range))
                &&& is_finished ==> rows_of_workers(sent) == services_in_range(
                    table.rows_by_row_group(),
                    range,
                )
            },
{
    let ghost row_groups = table.rows_by_row_group();
    let columns = vec![2, 1];
    assert(columns@ =~= scanned_columns());
    let batches = scan_table(dispatcher, table, columns);
    let worker_count = batches.dispatcher().worker_count();
    let ghost definitions = Seq::new(
        worker_count as nat,
        |w: int| keeps_services(range),
    );
    let mut keepers: Vec<KeepServicesFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            keepers.len() == worker,
            definitions == Seq::new(
                worker_count as nat,
                |w: int| keeps_services(range),
            ),
            forall|w: int|
                0 <= w < keepers.len() ==> builds(#[trigger] keepers[w], definitions[w]),
    {
        keepers.push(KeepServicesFactory { range });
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
            let scanned = rows_with_columns(row_groups, scanned_columns());
            received_rows_were_scanned(sent, received, scanned, w, i);
            received_batches_have_types(sent, received, log_row_types());
            scanned_rows_are_log_rows(row_groups);
        }
    }
    proof {
        keep_services_is_proved();
        assert(definitions_of(keepers@) =~= definitions);
    }
    let services = batches.chain(channels, keepers).boxed();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool|
            sent.len() == worker_count && #[trigger] services.can_send(sent, is_finished) implies {
            &&& rows_of_workers(sent).subset_of(services_in_range(row_groups, range))
            &&& is_finished ==> rows_of_workers(sent) == services_in_range(row_groups, range)
        } by {
            let (scanned, received) = choose|
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& scanned.len() == worker_count
                    &&& #[trigger] batches.can_send(scanned, is_finished)
                    &&& #[trigger] channels.can_deliver(scanned, received, is_finished)
                    &&& operators_can_send(definitions, received, sent, is_finished)
                };
            assert(arrives_at_any_worker(scanned, received, is_finished));
            kept_services_are_in_range(row_groups, range, scanned, received, sent, is_finished);
        }
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            services.can_send(sent, is_finished) implies have_types(
            sent,
            seq![Type::Utf8],
        ) by {
            let received = choose|received: Seq<Seq<RecordBatch>>| #[trigger]
                operators_can_send(definitions, received, sent, is_finished);
            assert forall|w: int, i: int|
                0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).column_types() == seq![Type::Utf8] by {
                assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
            }
        }
    }
    services
}

pub fn answer_plan(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (answer: BoxedChain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    let table = &tables[0];
    let ghost row_groups = table.rows_by_row_group();
    let start = constants.read_column::<Microseconds>(0).read(0).unwrap();
    let end = constants.read_column::<Microseconds>(1).read(0).unwrap();
    let range = TimeRange { start, end };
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
        assert(accepts_table_types(0, table.column_types()));
        assert(pick_columns(table.column_types(), scanned_columns()) =~= log_row_types());
    }
    let services = RecordBatchOperatorSpec::from_spec(read_services(dispatcher, table, range));
    let count_type = physical_arrow_type(&Type::Int64);
    let count = AggregationSlot::new(AggregationKind::CountStar, 0, count_type);
    let schema = create_row_key_schema(vec![physical_arrow_type(&Type::Utf8)], vec![true]);
    let key = vec![0];
    let slots = vec![count];
    proof {
        let types = seq![Type::Utf8];
        let grouping = grouping_of::<RowKeyExtractor, Compiled<(CountSlot,)>>(
            key@,
            slots@,
            schema,
        );
        compiled_keeps_its_functions::<(CountSlot,), NoSeenMask>();
        assert(key@ =~= seq![0usize]);
        assert(pick_columns(types, key@) =~= grouping.returned_key_types());
        assert(grouping.functions(types) =~= count_star());
        assert(can_be_grouped(services, types, grouping, None));
        services_are_counted_like_rows(rows_in_range(row_groups, range), key@);
        one_right_value_makes_one_right_output(
            services_in_range(row_groups, range),
            read_columns(key@),
            count_star(),
        );
    }
    services.group_by_aggregate::<RowKeyExtractor, Compiled<(CountSlot,)>>(
        key,
        slots,
        None,
        schema,
    ).into_spec()
}

} // verus!
