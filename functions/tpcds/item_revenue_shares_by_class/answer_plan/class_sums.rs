//! The last steps of the plan: the sum of the class next to the sum of each item, and the order
//! of the answer. Pivot's window may send its rows in several ways, so these steps say what they
//! make of the rows that it sent.

use super::kit_group::{GroupFunction, make_room_for_sums, sums_always_have_room};
use super::kit_order::sort_keys;
use super::kit_rows::sends_exactly;
use super::plan_parts::{only_class, sum_of_class, with_class_sums};
use arrow_array::RecordBatch;
use dispatch::{OrderBy, RecordBatchOperatorSpec, WindowSpec};
use planner::types::Type;
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::group_by::values::sums_have_room;
use sql_semantics::pipeline::sort::{can_be_sorted, sends_sorted, sort_all, sort_key};
use sql_semantics::pipeline::window::{
    are_window_results, can_compute_window, compute_window, meaning_of, result_type,
};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_workers};
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::order::{SortKey, sort};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// The types of an item without its key, and the sum of its sales.
pub open spec fn types_of_sums() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The sums of the items with those of their classes, as pivot's window computes them.
pub fn add_class_sums(
    sums: RecordBatchOperatorSpec,
    types: &Vec<Type>,
    Ghost(rows): Ghost<Rows>,
) -> (with_sums: RecordBatchOperatorSpec)
    requires
        types@ == types_of_sums(),
        sends_exactly(sums, rows, types@),
    ensures
        with_sums.worker_count() == sums.worker_count(),
        sends_types(
            with_sums,
            types_of_sums().push(Type::Decimal { precision: 38, scale: 2 }),
        ),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            with_sums.can_send(sent, true) ==> with_class_sums(rows)(rows_of_workers(sent)),
{
    let functions = vec![GroupFunction::Sum(5)];
    let ghost added = functions@;
    let counted = make_room_for_sums(sums, &functions, types);
    let spec = WindowSpec {
        partition_by: vec![3],
        order_by: Vec::new(),
        functions: vec![
            dispatch::WindowFunction::RunningSum { column: 5, through_tie_group: true },
        ],
        row_limit: None,
    };
    let ghost window_types = types_of_sums();
    let ghost given = spec;
    proof {
        assert(!window_types.contains(Type::Variant));
        assert forall|taken: Seq<Seq<RecordBatch>>, i: int|
            #![trigger counted.can_send(taken, false), spec.functions@[i]]
            taken.len() == counted.worker_count() && counted.can_send(taken, false) && 0 <= i
                < spec.functions@.len() implies (spec.functions@[i] matches
            dispatch::WindowFunction::RunningSum { column, .. } ==> sums_have_room(
            rows_of_workers(taken),
            column as int,
            window_types[column as int],
            true,
        )) by {
            assert(sums_always_have_room(counted, added, window_types));
            assert(added[0] is Sum);
        }
        assert(can_compute_window(counted, window_types, spec));
    }
    let with_sums = counted.window(spec);
    proof {
        assert(window_types + given.functions@.map_values(
            |function: dispatch::WindowFunction| result_type(function, window_types),
        ) =~= types_of_sums().push(Type::Decimal { precision: 38, scale: 2 }));
        assert(read_columns(given.partition_by@) =~= only_class());
        assert(given.order_by@.map_values(|column: OrderBy| sort_key(column)) =~= Seq::<
            SortKey,
        >::empty());
        assert(given.functions@.map_values(
            |function: dispatch::WindowFunction| meaning_of(function, window_types),
        ) =~= sum_of_class());
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            with_sums.can_send(sent, true) implies with_class_sums(rows)(rows_of_workers(sent)) by {
            assert(can_compute_window(counted, window_types, given));
            let (taken, all) = choose|taken: Seq<Seq<RecordBatch>>, all: Rows|
                {
                    &&& taken.len() == counted.worker_count()
                    &&& #[trigger] counted.can_send(taken, true)
                    &&& #[trigger] are_window_results(
                        all,
                        rows_of_workers(taken),
                        window_types,
                        given,
                    )
                    &&& rows_of_workers(sent) == all
                };
            assert(rows_of_workers(taken) == rows);
            assert(compute_window(rows, window_types, given)(all));
        }
    }
    with_sums
}

/// Puts the rows that `chain` sent in order, whichever they are.
pub fn sort_sent_rows(
    chain: RecordBatchOperatorSpec,
    columns: Vec<OrderBy>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types),
        can_be_sorted(types, columns@),
        !types.contains(Type::Variant),
    ensures
        sorted.worker_count() == chain.worker_count(),
        sorted.is_in_order(),
        sends_types(sorted, types),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sorted.can_send(sent, true) ==> exists|taken: Seq<Seq<RecordBatch>>| #[trigger]
                chain.can_send(taken, true) && is_an_answer(
                    sent,
                    sort(rows_of_workers(taken), sort_keys(columns@)),
                ),
{
    let ghost keys = columns@;
    let sorted = chain.order_by(columns);
    proof {
        assert(sends_sorted(sorted, chain, keys));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sorted.can_send(sent, true) implies exists|taken: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(taken, true) && is_an_answer(
                sent,
                sort(rows_of_workers(taken), sort_keys(keys)),
            ) by {
            let (taken, output, sent_rows) = choose|
                taken: Seq<Seq<RecordBatch>>,
                output: Seq<Row>,
                sent_rows: Seq<Row>,
            |
                {
                    &&& taken.len() == chain.worker_count()
                    &&& #[trigger] chain.can_send(taken, true)
                    &&& sort_all(taken, keys)(output)
                    &&& #[trigger] sent_rows.is_prefix_of(output)
                    &&& sent_rows == output
                    &&& #[trigger] arrive_in_order(sent, sent_rows)
                };
            assert(sort(rows_of_workers(taken), sort_keys(keys))(output));
            assert(chain.can_send(taken, true));
        }
    }
    sorted
}

} // verus!
