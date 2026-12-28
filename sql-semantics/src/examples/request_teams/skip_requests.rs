//! A second chain for the plan in `pivot_plan`, with dispatch's own join. The join publishes the
//! smallest and the largest id of a service before it looks at any request, and often the set of all
//! ids. So the scan of the requests can leave out row groups without a service in between, and a
//! filter can leave out requests to other services.

use super::super::scan_table::scan_table;
#[cfg(verus_only)]
use super::super::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scanned_rows_are_from_the_table,
};
#[cfg(verus_only)]
use super::join_pairs::{both_columns, have_same_key, id_and_team, requests_with_teams};
use super::keep_requests::keep_requests_with_a_service;
#[cfg(verus_only)]
use super::keep_requests::{gets_all_ids, names_a_service};
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_output, table_count,
};
#[cfg(verus_only)]
use crate::facts::arrivals::rows_of_workers_are_rows_of_batches;
#[cfg(verus_only)]
use crate::facts::joined_rows::{have_a_match, join, join_both_left, nothing_matches};
#[cfg(verus_only)]
use crate::facts::projected_rows::{
    all_columns_are_the_row, fewer_rows_have_fewer_projected, project_both,
    projected_row_has_a_source,
};
#[cfg(verus_only)]
use crate::facts::table_rows::{each_row_is_in_a_row_group, passing_rows_are_read};
#[cfg(verus_only)]
use crate::facts::whole_columns::{projection_reads_whole_columns, whole_columns_have_their_types};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, pick_columns};
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::Chain;
use crate::pipeline::column_type::create_field;
#[cfg(verus_only)]
use crate::pipeline::column_type::field_types;
#[cfg(verus_only)]
use crate::pipeline::column_value::is_null_or;
#[cfg(verus_only)]
use crate::pipeline::join::{
    build_input, can_join, can_publish, compare_keys, has_value, join_rows, output_columns,
    probe_input, sends_join,
};
#[cfg(verus_only)]
use crate::pipeline::slots::ValueSlot;
use crate::pipeline::slots::{create_boundary_slot, create_key_bitset_slot};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::scan::predicate::conditions_of;
#[cfg(verus_only)]
use crate::scan::row_group_filter::{
    LeavesOutRowGroups, can_rule_out, condition_with, name_comparison, rows_to_read,
};
#[cfg(verus_only)]
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::{Expression, compare, evaluate};
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, passes_all, project, read_columns};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, JoinBuildFilter, JoinKind, JoinSpec, Projection, RecordBatchOperatorSpec,
};
#[cfg(verus_only)]
use parquet_engine::RowGroupFilter;
use parquet_engine::{ParquetTable, table_input_with_filter_and_eq_predicates};
use planner::catalog::DynamicScanPredicate;
use planner::types::{Type, physical_arrow_type};
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan,
};

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns with the service and the id of a request.
spec fn request_columns() -> Seq<usize> {
    seq![1usize, 0]
}

/// The columns with the id and the team of a service.
spec fn service_columns() -> Seq<usize> {
    seq![0usize, 1]
}

/// Whether every id of `services` is at least `value`, or at most `value` for `GreaterEqual`.
spec fn bounds_ids(services: Rows, compare_type: CompareType) -> spec_fn(Value) -> bool {
    |value: Value|
        value is Integer && forall|id: Value| #[trigger]
            has_value(services, 0, id) ==> compare(value, compare_type, id) == Value::Boolean(true)
}

/// The requests that the scan has to read are enough for the join.
proof fn other_requests_have_no_team(all: Rows, read: Rows, services: Rows)
    requires
        read.subset_of(all),
        all.filter(names_a_service(services, 0)).subset_of(read),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> row.len() == 2 && is_null_or::<i64>(row, 0),
        forall|row: Row| #[trigger]
            services.count(row) > 0 ==> row.len() == 2 && is_null_or::<i64>(row, 0),
    ensures
        join(read, services, have_same_key()) == join(all, services, have_same_key()),
{
    let conditions = have_same_key();
    let others = all.sub(read);
    assert(all =~= read.add(others));
    assert forall|request: Row, service: Row|
        others.count(request) > 0 && services.count(service) > 0 implies !passes_all(
        conditions,
        #[trigger] (request + service),
    ) by {
        let pair = request + service;
        assert(all.count(request) > 0);
        assert(!names_a_service(services, 0)(request)) by {
            let needed = all.filter(names_a_service(services, 0));
            assert(needed.count(request) <= read.count(request));
        }
        if passes_all(conditions, pair) {
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(conditions[0], pair) == Value::Boolean(true));
            assert(pair[0] == request[0] && pair[2] == service[0]);
            assert(has_value(services, 0, request[0]));
        }
    }
    assert(!have_a_match(others, services, conditions));
    nothing_matches(others, services, conditions);
    join_both_left(read, others, services, conditions);
    assert(join(read, services, conditions).add(Multiset::empty()) =~= join(
        read,
        services,
        conditions,
    ));
}

/// The scan of the requests with a filter on the smallest and the largest id.
proof fn requests_with_a_service_are_read(
    table: &ParquetTable,
    filter: Option<RowGroupFilter>,
    predicates: Seq<DynamicScanPredicate>,
    services: Rows,
)
    requires
        predicates.len() == 2,
        predicates[0].column_idx == 1,
        name_comparison(predicates[0].compare_type) is GreaterEqual,
        forall|value: Value| #[trigger]
            predicates[0].slot.allows(value) ==> bounds_ids(services, CompareType::LessEqual)(value),
        predicates[1].column_idx == 1,
        name_comparison(predicates[1].compare_type) is LessEqual,
        forall|value: Value| #[trigger]
            predicates[1].slot.allows(value) ==> bounds_ids(services, CompareType::GreaterEqual)(
                value,
            ),
        filter matches Some(filter) ==> forall|row_group: int|
            0 <= row_group < table.rows_by_row_group().len() && #[trigger] filter.can_leave_out(
                table.row_group(row_group),
            ) ==> exists|i: int|
                0 <= i < predicates.len() && can_rule_out(
                    #[trigger] predicates[i],
                    table.rows_by_row_group()[row_group],
                ),
        forall|row_group: int, i: int|
            0 <= row_group < table.rows_by_row_group().len() && 0 <= i
                < table.rows_by_row_group()[row_group].len() ==> accepts_row(
                0,
                #[trigger] table.rows_by_row_group()[row_group][i],
            ),
    ensures
        rows_to_read(table, filter).subset_of(table_rows(table.rows_by_row_group())),
        table_rows(table.rows_by_row_group()).filter(names_a_service(services, 1)).subset_of(
            rows_to_read(table, filter),
        ),
{
    let table_rows = table.rows_by_row_group();
    let passes = names_a_service(services, 1);
    if let Some(filter) = filter {
        assert forall|row_group: int, i: int|
            0 <= row_group < table_rows.len() && 0 <= i < table_rows[row_group].len()
                && filter.can_leave_out(table.row_group(row_group)) implies !passes(
            #[trigger] table_rows[row_group][i],
        ) by {
            let row = table_rows[row_group][i];
            let p = choose|p: int|
                0 <= p < predicates.len() && can_rule_out(
                    #[trigger] predicates[p],
                    table_rows[row_group],
                );
            let predicate = predicates[p];
            let value = choose|value: Value|
                {
                    &&& value != Value::Null
                    &&& #[trigger] predicate.slot.allows(value)
                    &&& forall|i: int|
                        0 <= i < table_rows[row_group].len() ==> evaluate(
                            condition_with(predicate, value),
                            #[trigger] table_rows[row_group][i],
                        ) != Value::Boolean(true)
                };
            assert(accepts_row(0, row));
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(condition_with(predicate, value), row) == compare(
                row[1],
                name_comparison(predicate.compare_type),
                value,
            ));
        }
    }
    passing_rows_are_read(table, filter, passes);
}

/// The columns that the scan sends of requests with a service are those of all such requests.
proof fn needed_requests_arrive(all: Rows, read: Rows, services: Rows)
    requires
        read.subset_of(all),
        all.filter(names_a_service(services, 1)).subset_of(read),
    ensures
        ({
            let columns = read_columns(request_columns());
            &&& project(read, columns).subset_of(project(all, columns))
            &&& project(all, columns).filter(names_a_service(services, 0)).subset_of(
                project(read, columns),
            )
        }),
{
    let columns = read_columns(request_columns());
    let others = all.sub(read);
    fewer_rows_have_fewer_projected(read, all, columns);
    assert(all =~= read.add(others));
    project_both(read, others, columns);
    let needed = project(all, columns).filter(names_a_service(services, 0));
    assert forall|request: Row| #[trigger] needed.count(request) <= project(read, columns).count(
        request,
    ) by {
        if needed.count(request) > 0 && project(others, columns).count(request) > 0 {
            projected_row_has_a_source(others, columns, request);
            let source = choose|source: Row| #[trigger]
                others.count(source) > 0 && evaluate_each(columns, source) == request;
            assert(request[0] == source[1]);
            assert(names_a_service(services, 1)(source));
            let passing = all.filter(names_a_service(services, 1));
            assert(passing.count(source) <= read.count(source));
        }
    }
}

/// Dispatch's join sends the rows of the plan.
proof fn joined_rows_are_the_answer(read: Rows, services: Rows)
    requires
        forall|row: Row| #[trigger] read.count(row) > 0 ==> row.len() == 2,
        forall|row: Row| #[trigger] services.count(row) > 0 ==> row.len() == 2,
    ensures
        project(join(read, services, have_same_key()), id_and_team()) == requests_with_teams(
            read,
            services,
        ),
{
    let pairs = join(read, services, have_same_key());
    let rows = project(pairs, id_and_team());
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies evaluate_each(
        both_columns(),
        row,
    ) == row by {
        projected_row_has_a_source(pairs, id_and_team(), row);
        assert(evaluate_each(both_columns(), row) =~= row);
    }
    all_columns_are_the_row(rows, both_columns());
}

/// Returns the rows that the plan returns.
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
    let (request_table, service_table) = (&tables[0], &tables[1]);
    let ghost all_requests = table_rows(request_table.rows_by_row_group());
    let ghost requests = project(all_requests, read_columns(request_columns()));
    let ghost services = rows_with_columns(service_table.rows_by_row_group(), service_columns());
    let ghost row_types = seq![Type::Int64, Type::Int64];
    let ghost service_types = seq![Type::Int64, Type::Utf8];
    proof {
        let (requested, serviced) = (tables[0].column_types(), tables[1].column_types());
        assert(accepts_table_types(0, requested) && accepts_table_types(1, serviced));
        assert(pick_columns(requested, request_columns()) =~= row_types);
        assert(pick_columns(serviced, service_columns()) =~= service_types);
        rows_have_an_id(tables@);
    }
    let min_slot = create_boundary_slot(
        Ghost(Type::Int64),
        Ghost(bounds_ids(services, CompareType::LessEqual)),
    );
    let max_slot = create_boundary_slot(
        Ghost(Type::Int64),
        Ghost(bounds_ids(services, CompareType::GreaterEqual)),
    );
    let key_bitset_slot = create_key_bitset_slot(
        Ghost(Type::Int64),
        Ghost(
            |has_key: spec_fn(Value) -> bool|
                forall|id: Value| #[trigger] has_key(id) == has_value(services, 0, id),
        ),
    );
    let columns = vec![0, 1];
    assert(columns@ =~= service_columns());
    let service_batches = RecordBatchOperatorSpec::from_spec(
        scan_table(dispatcher, service_table, columns),
    );
    let predicates = vec![
        DynamicScanPredicate {
            column_idx: 1,
            compare_type: planner::expression::CompareType::GreaterEqual,
            slot: min_slot.clone(),
        },
        DynamicScanPredicate {
            column_idx: 1,
            compare_type: planner::expression::CompareType::LessEqual,
            slot: max_slot.clone(),
        },
    ];
    let ghost given = predicates@;
    let filter = request_table.build_row_group_filter(predicates);
    let columns = vec![1, 0];
    assert(columns@ =~= request_columns());
    let projection = Projection { column_indices: columns, extracts: Vec::new() };
    let no_conditions = Arc::new(Vec::new());
    let ghost to_read = rows_to_read(&**request_table, filter);
    let ghost read = project(to_read, read_columns(request_columns()));
    proof {
        requests_with_a_service_are_read(&**request_table, filter, given, services);
        needed_requests_arrive(all_requests, to_read, services);
        assert(crate::sql::operator::filter(to_read, conditions_of(no_conditions@)) =~= to_read);
        projection_reads_whole_columns(&projection);
        whole_columns_have_their_types(request_columns(), request_table.column_types());
    }
    let request_batches = table_input_with_filter_and_eq_predicates(
        dispatcher,
        request_table,
        projection,
        false,  // add_row_group_metadata
        filter,
        None,
        no_conditions,
    );
    assert(gets_all_ids(*key_bitset_slot, services));
    let needed_batches = keep_requests_with_a_service(
        request_batches,
        key_bitset_slot.clone(),
        Ghost(services),
    );
    let spec = JoinSpec {
        kind: JoinKind::Inner,
        probe_key_indices: vec![0],
        build_key_indices: vec![0],
        probe_output_indices: vec![1],
        build_output_indices: vec![1],
        probe_fields: vec![create_field("id", &Type::Int64)],
        build_fields: vec![create_field("team", &Type::Utf8)],
        residual_filters: None,
        build_filters: vec![
            JoinBuildFilter { build_column: 0, min_slot, max_slot, key_bitset_slot },
        ],
    };
    let key_types = vec![physical_arrow_type(&Type::Int64)];
    let ghost (probe, build) = (probe_input(spec, row_types), build_input(spec, service_types));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            service_batches.can_send(sent, true) implies rows_of_workers(sent) == services by {
            rows_of_workers_are_rows_of_batches(sent);
        }
        assert(can_publish(spec.build_filters[0], service_batches, service_types));
        assert(field_types(spec.probe_fields@) =~= probe.output_types());
        assert(field_types(spec.build_fields@) =~= build.output_types());
        assert(can_join(
            spec,
            key_types@,
            (needed_batches, row_types),
            (service_batches, service_types),
            seq![],
        ));
        assert(!field_types(spec.build_fields@).contains(Type::Variant));
    }
    let joined = needed_batches.join(service_batches, &key_types, spec);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            joined.can_send(sent, true) implies rows_of_workers(sent) == plan_output(
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
        ) by {
            let conditions = compare_keys(spec.kind, probe, CompareType::Equal, build) + seq![];
            assert(sends_join(
                joined,
                spec.kind,
                (needed_batches, probe),
                (service_batches, build),
                conditions,
            ));
            assert(conditions =~= have_same_key());
            assert(output_columns(spec.kind, probe, build) =~= id_and_team());
            let (probe_sent, build_sent) = choose|
                probe_sent: Seq<Seq<RecordBatch>>,
                build_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] needed_batches.can_send(probe_sent, true)
                    &&& #[trigger] service_batches.can_send(build_sent, true)
                    &&& rows_of_workers(sent) == project(
                        join_rows(
                            spec.kind,
                            (probe, rows_of_workers(probe_sent)),
                            (build, rows_of_workers(build_sent)),
                            conditions,
                        ),
                        output_columns(spec.kind, probe, build),
                    )
                };
            let arrived = rows_of_workers(probe_sent);
            assert forall|row: Row| #[trigger] arrived.count(row) > 0 implies row.len() == 2 by {
                assert(requests.count(row) > 0);
            }
            other_requests_have_no_team(requests, arrived, services);
            joined_rows_are_the_answer(arrived, services);
            a_scan_is_a_projection(tables[1].rows_by_row_group(), service_columns());
            assert(read_columns(request_columns()) =~= seq![
                Expression::Column(1),
                Expression::Column(0),
            ]);
            assert(read_columns(service_columns()) =~= seq![
                Expression::Column(0),
                Expression::Column(1),
            ]);
        }
    }
    joined.into_spec()
}

/// The rows that the join gets have two columns, and the first of them has an id or NULL.
proof fn rows_have_an_id(tables: Seq<Arc<ParquetTable>>)
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        ({
            let requests = project(
                table_rows(tables[0].rows_by_row_group()),
                read_columns(request_columns()),
            );
            let services = rows_with_columns(tables[1].rows_by_row_group(), service_columns());
            &&& forall|row: Row| #[trigger]
                requests.count(row) > 0 ==> row.len() == 2 && is_null_or::<i64>(row, 0)
            &&& forall|row: Row| #[trigger]
                services.count(row) > 0 ==> row.len() == 2 && is_null_or::<i64>(row, 0)
        }),
{
    let (requests, services) = (tables[0].rows_by_row_group(), tables[1].rows_by_row_group());
    let columns = read_columns(request_columns());
    each_row_is_in_a_row_group(requests, |row: Row| accepts_row(0, row));
    assert forall|row: Row| #[trigger]
        project(table_rows(requests), columns).count(row) > 0 implies row.len() == 2
        && is_null_or::<i64>(row, 0) by {
        projected_row_has_a_source(table_rows(requests), columns, row);
        let source = choose|source: Row| #[trigger]
            table_rows(requests).count(source) > 0 && evaluate_each(columns, source) == row;
        assert(accepts_row(0, source));
        assert(row[0] == source[1]);
    }
    assert forall|row: Row| #[trigger]
        rows_with_columns(services, service_columns()).count(row) > 0 implies row.len() == 2
        && is_null_or::<i64>(row, 0) by {
        scanned_rows_are_from_the_table(services, service_columns(), row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < services.len() && 0 <= i < services[row_group].len() && row
                == pick_columns(#[trigger] services[row_group][i], service_columns());
        assert(accepts_row(1, services[row_group][i]));
        assert(row[0] == services[row_group][i][0]);
    }
}

} // verus!
