//! The chain of the wanted keys that one column of a table holds, read with
//! `see_wanted_keys.rs`: once the chain with the wanted keys has finished, each worker reads row
//! groups of the column until it has seen every wanted key, or all of its row groups.
//!
//! What the chain has sent when it is finished (`are_seen_keys`): every row is a wanted key that
//! the column holds, and every wanted key that the column holds is among the rows. A worker
//! sends each key once, so a key comes as often as there are workers that saw it.
//!
//! Why that is right: a key that a worker sends is in a range it took, and those are rows of
//! the table. And a wanted key of the column that no worker sends was seen by none, so every
//! worker asked for all its row groups, and then one of them took the range with the key.

use super::kit_rows::sends_exactly;
use super::page_key_chains::keys_in_column;
use super::page_key_tables::{KeyTables, are_all_tables_of, list_keys_once};
use super::page_ranges::is_range_of;
use super::page_requested_ranges::{
    ReadRange, a_cut_range_is_of_a_row_group, are_cut_for, are_requests_of_row_groups,
    are_wanted_rows_requested, is_read_for_share, plan_late_requests, read_requested_ranges,
    rows_of_read_range, taken_rows_are_wanted_table_rows,
};
use super::page_select_rows::KeySet;
use super::see_wanted_keys::{
    KeySearch, SeeWantedKeys, WorkerShare, asks_for_whole_share, is_wanted_row, search_for,
    see_wanted_keys_is_proved, sees_wanted_keys,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, return_to_worker_mpsc};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::carry_info::all_have_info;
use sql_semantics::examples::read_pages::has_rows_of_types;
use sql_semantics::examples::read_pages::row_groups::request_row_group;
use sql_semantics::examples::return_rows::Reader;
use sql_semantics::examples::scan_table::rows_with_columns;
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, all_items_arrive, each_item_is_in_a_list, rows_in,
    rows_of_workers_are_rows_of_batches,
};
use sql_semantics::facts::row_bags::{
    find_item_with_row, rows_of_items, rows_of_lists, rows_of_one_item_are_among_all,
};
use sql_semantics::facts::whole_columns::whole_columns_have_their_types;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, have_types, operator_can_send, operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::operator::{
    OperatorDefinition, Taken, UnarySpec, items_sent, items_taken,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::scan::request_injector::RequestSender;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::table_reads::{ReadRequest, Request};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `seen` has the rows of `column_rows` that have one of `keys`, each any number of
/// times, and no other row.
pub open spec fn are_seen_keys(seen: Rows, keys: KeySet, column_rows: Rows) -> bool {
    forall|row: Row|
        #![trigger seen.count(row)]
        #![trigger column_rows.count(row)]
        seen.count(row) > 0 <==> is_wanted_row(keys, row) && column_rows.count(row) > 0
}

/// What the operators of all workers do, where `requests[w]` is all that worker `w` reads.
pub open spec fn seeing_definitions(
    search: KeySearch,
    requests: Seq<Seq<Request>>,
) -> Seq<OperatorDefinition<ReadRange, RecordBatch>> {
    Seq::new(
        requests.len(),
        |w: int| sees_wanted_keys(search, requests.len() as int, w, requests[w]),
    )
}

/// What the operator of worker `worker` says of the ranges it took and the batches it sent,
/// once it is finished.
spec fn has_seen_its_share(
    search: KeySearch,
    requests: Seq<Seq<Request>>,
    worker: int,
    taken: Seq<ReadRange>,
    sent: Seq<RecordBatch>,
) -> bool {
    let worker_count = requests.len() as int;
    let sent_rows = rows_of_items(sent, rows_in());
    let taken_rows = rows_of_items(taken, rows_of_read_range());
    &&& forall|i: int| 0 <= i < taken.len() ==> is_read_for_share(#[trigger] taken[i], worker_count)
    &&& forall|i: int|
        0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == seq![Type::Int32]
    &&& forall|row: Row| #[trigger]
        sent_rows.count(row) > 0 ==> is_wanted_row(search.keys, row) && taken_rows.count(row) > 0
    &&& forall|row: Row|
        is_wanted_row(search.keys, row) && #[trigger] sent_rows.count(row) == 0 ==> {
            &&& asks_for_whole_share(search, worker_count, worker, requests[worker])
            &&& taken_rows.count(row) == 0
        }
}

/// What the operators of all workers have sent when they are finished are the wanted keys that
/// the column holds.
proof fn seen_keys_arrive(
    search: KeySearch,
    requests: Seq<Seq<Request>>,
    cut: Seq<Seq<ReadRange>>,
    taken: Seq<Seq<ReadRange>>,
    sent: Seq<Seq<RecordBatch>>,
)
    requires
        search.is_valid(),
        requests.len() <= usize::MAX,
        requests.len() == 0 ==> forall|row_group: int|
            0 <= row_group < search.table.rows_by_row_group().len()
                ==> (#[trigger] search.table.rows_by_row_group()[row_group]).len() == 0,
        are_requests_of_row_groups(requests, search.table, search.columns),
        are_cut_for(cut, requests, true),
        arrives_at_any_worker(cut, taken, true),
        operators_can_send(seeing_definitions(search, requests), taken, sent, true),
    ensures
        have_types(sent, seq![Type::Int32]),
        are_seen_keys(
            rows_of_items(sent.flatten_alt(), rows_in()),
            search.keys,
            rows_with_columns(search.table.rows_by_row_group(), search.columns),
        ),
{
    let table = search.table;
    let columns = search.columns;
    let keys = search.keys;
    let row_groups = table.rows_by_row_group();
    let worker_count = requests.len() as int;
    let definitions = seeing_definitions(search, requests);
    let rows_of_sent = |items: Seq<RecordBatch>| rows_of_items(items, rows_in());
    let rows_of_taken = |items: Seq<ReadRange>| rows_of_items(items, rows_of_read_range());
    let seen = rows_of_items(sent.flatten_alt(), rows_in());
    let taken_rows = rows_of_items(taken.flatten_alt(), rows_of_read_range());
    let all = rows_with_columns(row_groups, columns);
    rows_of_lists(sent, rows_in());
    rows_of_lists(taken, rows_of_read_range());
    assert forall|w: int| 0 <= w < sent.len() implies #[trigger] has_seen_its_share(
        search,
        requests,
        w,
        taken[w],
        sent[w],
    ) by {
        assert(operator_can_send(definitions[w], taken[w], sent[w], true));
    }
    assert forall|w: int, i: int| 0 <= w < taken.len() && 0 <= i < taken[w].len() implies is_read_for_share(
        #[trigger] taken[w][i],
        worker_count,
    ) by {
        assert(has_seen_its_share(search, requests, w, taken[w], sent[w]));
    }
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).column_types() == seq![Type::Int32] by {
        assert(has_seen_its_share(search, requests, w, taken[w], sent[w]));
    }
    let is_none = |row: Row| false;
    assert(are_wanted_rows_requested(requests, table, columns, is_none));
    taken_rows_are_wanted_table_rows(table, columns, requests, cut, taken, is_none, true);
    assert forall|row: Row| seen.count(row) > 0 implies is_wanted_row(keys, row) && all.count(row)
        > 0 by {
        let w = find_item_with_row(sent, rows_of_sent, row);
        assert(has_seen_its_share(search, requests, w, taken[w], sent[w]));
        rows_of_one_item_are_among_all(taken, w, rows_of_taken);
        assert(rows_of_taken(taken[w]).count(row) > 0);
        assert(taken_rows.count(row) > 0);
    }
    assert forall|row: Row| is_wanted_row(keys, row) && all.count(row) > 0 implies seen.count(row)
        > 0 by {
        if seen.count(row) == 0 {
            let is_row = |other: Row| other == row;
            assert forall|w: int| 0 <= w < sent.len() implies asks_for_whole_share(
                search,
                worker_count,
                w,
                #[trigger] requests[w],
            ) && rows_of_taken(taken[w]).count(row) == 0 by {
                rows_of_one_item_are_among_all(sent, w, rows_of_sent);
                assert(rows_of_sent(sent[w]).count(row) == 0);
                assert(has_seen_its_share(search, requests, w, taken[w], sent[w]));
            }
            assert forall|row_group: int, i: int|
                0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() && is_row(
                    pick_columns(#[trigger] row_groups[row_group][i], columns),
                ) implies requests[row_group % worker_count].contains(
                request_row_group(table, row_group, columns),
            ) by {
                assert(row_groups[row_group].len() > 0);
                assert(worker_count > 0);
                vstd::arithmetic::div_mod::lemma_mod_bound(row_group, worker_count);
                let w = row_group % worker_count;
                assert(asks_for_whole_share(search, worker_count, w, requests[w]));
            }
            assert(are_wanted_rows_requested(requests, table, columns, is_row));
            taken_rows_are_wanted_table_rows(table, columns, requests, cut, taken, is_row, true);
            assert(taken_rows.filter(is_row).count(row) == all.filter(is_row).count(row));
            assert(taken_rows.count(row) > 0);
            let w = find_item_with_row(taken, rows_of_taken, row);
            assert(asks_for_whole_share(search, worker_count, w, requests[w]) && rows_of_taken(
                taken[w],
            ).count(row) == 0);
            assert(false);
        }
    }
}

/// The closure that creates the operator of one worker.
fn create_with_keys(
    share: WorkerShare,
    Ghost(search): Ghost<KeySearch>,
    Ghost(key_rows): Ghost<Rows>,
) -> (create: impl FnOnce(AllSent<KeyTables>) -> SeeWantedKeys)
    requires
        share.is_for(search),
        search.keys == keys_in_column(key_rows, 0),
    ensures
        forall|keys: AllSent<KeyTables>|
            are_all_tables_of(keys@, seq![key_rows], seq![0usize], seq![false])
                ==> #[trigger] creates_after(create, keys, share.definition(search)),
{
    move |keys: AllSent<KeyTables>| -> (operator: SeeWantedKeys)
        requires
            are_all_tables_of(keys@, seq![key_rows], seq![0usize], seq![false]),
        ensures
            operator.invariant(),
            operator.definition() == share.definition(search),
            operator.history() == Seq::<Taken<ReadRange, RecordBatch>>::empty(),
        { SeeWantedKeys::create(keys, share, Ghost(search), Ghost(key_rows)) }
}

/// The keys of `wanted` that `column` of `table` holds: `wanted` sends `wanted_rows`, with its
/// keys in its only column. The table is read once `wanted` has finished, and only until every
/// wanted key was seen. A key can come more than once.
pub fn see_keys_in_column(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    column: usize,
    wanted: RecordBatchOperatorSpec,
    Ghost(wanted_rows): Ghost<Rows>,
) -> (seen: RecordBatchOperatorSpec)
    requires
        has_readable_columns(table.column_types(), seq![column]),
        table.column_types()[column as int] == Type::Int32,
        wanted.worker_count() == worker_count(*dispatcher),
        sends_exactly(wanted, wanted_rows, seq![Type::Int32]),
    ensures
        seen.worker_count() == worker_count(*dispatcher),
        !seen.is_in_order(),
        sends_types(seen, seq![Type::Int32]),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            seen.can_send(sent, true) ==> are_seen_keys(
                rows_of_workers(sent),
                keys_in_column(wanted_rows, 0),
                rows_with_columns(table.rows_by_row_group(), seq![column]),
            ),
{
    let ghost read = seq![column];
    let ghost search = search_for(&**table, read, keys_in_column(wanted_rows, 0));
    let ghost key_rows = seq![wanted_rows];
    let ghost key_types = seq![seq![Type::Int32]];
    let worker_count = dispatcher.worker_count();
    let key_chains = vec![wanted];
    let (key_columns, distinct) = (vec![0], vec![false]);
    proof {
        assert(key_columns@ =~= seq![0usize]);
        assert(distinct@ =~= seq![false]);
    }
    let keys = list_keys_once(key_chains, key_columns, distinct, Ghost(key_rows), Ghost(key_types));
    let columns = vec![column];
    assert(columns@ =~= read);
    let (ranges, senders, Ghost(requests)) = read_requested_ranges(dispatcher, table, columns);
    let ghost all_senders = senders@;
    let ghost definitions = seeing_definitions(search, requests);
    let mut create = Vec::new();
    for sender in iter: senders
        invariant
            iter.seq() == all_senders,
            all_senders.len() == worker_count == requests.len(),
            create.len() == iter.index(),
            definitions == seeing_definitions(search, requests),
            search == search_for(&**table, read, keys_in_column(wanted_rows, 0)),
            read == seq![column],
            search.is_valid(),
            key_rows == seq![wanted_rows],
            key_types == seq![seq![Type::Int32]],
            forall|w: int|
                0 <= w < all_senders.len() ==> {
                    let sender = #[trigger] all_senders[w];
                    &&& sender.plan() == plan_late_requests(**table, read)
                    &&& sender.requests() == requests[w]
                    &&& sender.sent() == Seq::<Request>::empty()
                    &&& !sender.closed()
                },
            forall|all_keys: AllSent<KeyTables>, w: int|
                are_all_tables_of(all_keys@, key_rows, seq![0usize], seq![false]) && 0 <= w
                    < create.len()
                    ==> #[trigger] creates_after(create[w], all_keys, definitions[w]),
    {
        let worker = create.len();
        let columns = vec![column];
        assert(columns@ =~= read);
        let share = WorkerShare { sender, table: table.clone(), columns, worker, worker_count };
        proof {
            assert(share.definition(search) == definitions[worker as int]);
        }
        create.push(create_with_keys(share, Ghost(search), Ghost(wanted_rows)));
    }
    let ghost definitions_after = |all: Seq<KeyTables>| definitions;
    let channels = return_to_worker_mpsc(worker_count);
    proof {
        assert forall|cut: Seq<Seq<ReadRange>>, w: int, i: int|
            cut.len() == worker_count && ranges.can_send(cut, false) && 0 <= w < cut.len() && 0 <= i
                < cut[w].len() implies channels.can_carry(#[trigger] cut[w][i]) by {
            assert(are_cut_for(cut, requests, false));
            assert(all_have_info(cut[w], Reader { worker: w as usize }));
            assert(cut[w][i].worker() == w);
        }
        assert forall|
            all: Seq<KeyTables>,
            cut: Seq<Seq<ReadRange>>,
            taken: Seq<Seq<ReadRange>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(keys, all) && cut.len() == worker_count && ranges.can_send(
                cut,
                false,
            ) && #[trigger] channels.can_deliver(cut, taken, false) && 0 <= w < taken.len() && 0
                <= i < taken[w].len() implies (definitions_after(all)[w].accepts)(
            taken[w].take(i),
            #[trigger] taken[w][i],
        ) by {
            assert(arrives_at_its_worker(cut, taken, false));
            let range = taken[w][i];
            assert(taken[w].to_multiset().contains(range));
            assert(cut.flatten_alt().to_multiset().contains(range));
            let at = cut.flatten_alt().index_of(range);
            each_item_is_in_a_list(cut, at);
            let (v, k) = choose|v: int, k: int|
                0 <= v < cut.len() && 0 <= k < cut[v].len() && #[trigger] cut[v][k]
                    == cut.flatten_alt()[at];
            if range.item.requested_rows().len() > 0 {
                a_cut_range_is_of_a_row_group(cut, requests, **table, read, v, k, false);
            }
            assert(is_range_of(range.item, **table, read));
            whole_columns_have_their_types(read, table.column_types());
            assert(pick_columns(table.column_types(), read) =~= seq![Type::Int32]);
            assert(has_rows_of_types(range.item, seq![Type::Int32]));
        }
        see_wanted_keys_is_proved();
    }
    let rows = chain_after(ranges, keys, channels, create, Ghost(definitions_after));
    let seen = RecordBatchOperatorSpec::from_spec(rows);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            seen.can_send(sent, is_finished) implies have_types(sent, seq![Type::Int32]) by {
            assert(rows.can_send(sent, is_finished));
            if is_before_start(sent, is_finished) {
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
                #[trigger] sent[w][i]).column_types() == seq![Type::Int32] by {
                    a_list_is_part_of_all(sent, w, i);
                }
            } else {
                let (all, cut, taken) = choose|
                    all: Seq<KeyTables>,
                    cut: Seq<Seq<ReadRange>>,
                    taken: Seq<Seq<ReadRange>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(keys, all)
                        &&& cut.len() == worker_count
                        &&& #[trigger] ranges.can_send(cut, is_finished)
                        &&& #[trigger] channels.can_deliver(cut, taken, is_finished)
                        &&& operators_can_send(definitions_after(all), taken, sent, is_finished)
                    };
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
                #[trigger] sent[w][i]).column_types() == seq![Type::Int32] by {
                    assert(operator_can_send(definitions[w], taken[w], sent[w], is_finished));
                }
            }
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            seen.can_send(sent, true) implies are_seen_keys(
            rows_of_workers(sent),
            keys_in_column(wanted_rows, 0),
            rows_with_columns(table.rows_by_row_group(), seq![column]),
        ) by {
            assert(rows.can_send(sent, true));
            assert(!is_before_start(sent, true));
            let (all, cut, taken) = choose|
                all: Seq<KeyTables>,
                cut: Seq<Seq<ReadRange>>,
                taken: Seq<Seq<ReadRange>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(keys, all)
                    &&& cut.len() == worker_count
                    &&& #[trigger] ranges.can_send(cut, true)
                    &&& #[trigger] channels.can_deliver(cut, taken, true)
                    &&& operators_can_send(definitions_after(all), taken, sent, true)
                };
            assert(are_cut_for(cut, requests, true));
            assert(arrives_at_its_worker(cut, taken, true));
            assert forall|i: int| 0 <= i < cut.flatten_alt().len() implies 0 <= (
            #[trigger] cut.flatten_alt()[i]).worker() < cut.len() by {
                each_item_is_in_a_list(cut, i);
                let (v, k) = choose|v: int, k: int|
                    0 <= v < cut.len() && 0 <= k < cut[v].len() && #[trigger] cut[v][k]
                        == cut.flatten_alt()[i];
                assert(all_have_info(cut[v], Reader { worker: v as usize }));
                assert(cut[v][k].worker() == v);
            }
            all_items_arrive(cut, taken);
            assert(arrives_at_any_worker(cut, taken, true));
            seen_keys_arrive(search, requests, cut, taken, sent);
            rows_of_workers_are_rows_of_batches(sent);
        }
    }
    seen
}

} // verus!
