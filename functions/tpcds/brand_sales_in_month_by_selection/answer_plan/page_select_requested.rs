//! The selective scan of `page_select_rows.rs` for a table that is stored by the column of its
//! first filter: once the keys are there, each worker asks only for the row groups that can
//! hold a key of that filter, so the other row groups are not read at all.
//!
//! Row group `g` belongs to worker `g % worker_count`. The operator of a worker is created once
//! the keys are there (`SelectRequestedRows::create`): it asks for the row groups of its worker
//! that a filter of row groups keeps, and then for no more. Each range that arrives comes with
//! the worker that read it, and the operator fails if that is not the worker that the row group
//! belongs to. `select_requested_rows_after` is the chain, over the ranges of
//! `page_requested_ranges::read_requested_ranges`. It sends the same rows as
//! `page_select_rows::select_rows_after`.

use super::page_ranges::is_range_of;
use super::page_requested_ranges::{
    ReadRange, a_cut_range_is_of_a_row_group, are_cut_for, are_requests_of_row_groups,
    are_wanted_rows_requested, is_read_for_share, plan_late_requests, rows_of_read_range,
    taken_rows_are_wanted_table_rows,
};
use super::page_select_rows::{
    RowSelector, Selection, is_allowed_key, selected_of_each, sent_rows_are_selected,
};
use sql_semantics::examples::carry_info::{WithInfo, all_have_info};
use sql_semantics::examples::return_rows::Reader;
use sql_semantics::examples::read_pages::has_rows_of_types;
use sql_semantics::examples::read_pages::row_groups::request_row_group;
use sql_semantics::examples::scan_table::rows_with_columns;
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, rows_in, taking_in_and_sending_goes_on,
};
use sql_semantics::facts::projected_rows::fewer_rows_have_fewer_projected;
use sql_semantics::facts::row_bags::{
    item_is_only_in_its_list, rows_of_both, rows_of_items, rows_of_one_item,
};
use sql_semantics::facts::whole_columns::{
    projection_reads_whole_columns, whole_columns_have_their_types,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, have_types, operator_can_send, operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, create_error, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::scan::parquet_table::{
    Table, can_be_projected, has_readable_columns, projected_columns,
};
use sql_semantics::scan::request_injector::RequestSender;
use sql_semantics::scan::row_group_filter::LeavesOutRowGroups;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::table_reads::{ReadRequest, Request};
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, OperatorIO, Projection, Sender, Unary, UnaryResult, WorkStatus,
    return_to_worker_mpsc,
};
use parquet_engine::{
    DecodeRange, ParquetTable, QueryRowGroupMetadata, RowGroupFilter, RowSelection,
};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether no row of a row group holds an allowed key of the first filter.
pub open spec fn holds_no_first_key(selection: Selection, row_group: int) -> bool {
    let column = selection.columns[selection.filter_columns[0] as int] as int;
    forall|i: int|
        0 <= i < selection.table.rows_by_row_group()[row_group].len() ==> !is_allowed_key(
            selection.key_sets[0],
            (#[trigger] selection.table.rows_by_row_group()[row_group][i])[column],
        )
}

/// Whether `requests` ask for every row group of `worker` that holds an allowed key of the
/// first filter.
pub open spec fn asks_for_share(
    selection: Selection,
    worker_count: int,
    worker: int,
    requests: Seq<Request>,
) -> bool {
    forall|row_group: int|
        0 <= row_group < selection.table.rows_by_row_group().len() && row_group % worker_count
            == worker ==> {
            ||| requests.contains(
                #[trigger] request_row_group(selection.table, row_group, selection.columns),
            )
            ||| holds_no_first_key(selection, row_group)
        }
}

/// The row groups of one worker, and what the worker asks for them with.
pub struct RowGroupShare {
    pub sender: RequestSender,
    pub table: Arc<ParquetTable>,
    /// The columns that are read.
    pub columns: Vec<usize>,
    pub worker: usize,
    pub worker_count: usize,
}

impl RowGroupShare {
    /// Whether nothing was asked for yet, and the columns are those of `selection`.
    pub open spec fn is_for(self, selection: Selection) -> bool {
        &&& self.worker < self.worker_count
        &&& *self.table == selection.table
        &&& self.columns@ == selection.columns
        &&& self.columns.len() > 0
        &&& has_readable_columns(self.table.column_types(), self.columns@)
        &&& self.sender.plan() == plan_late_requests(*self.table, self.columns@)
        &&& self.sender.sent() == Seq::<Request>::empty()
        &&& !self.sender.closed()
    }

    /// What the operator of the worker has to do.
    pub open spec fn definition(self, selection: Selection) -> OperatorDefinition<
        ReadRange,
        RecordBatch,
    > {
        selects_requested_rows(
            selection,
            self.worker_count as int,
            self.worker as int,
            self.sender.requests(),
        )
    }

    /// Asks for the row groups of the worker that `pruning` keeps and that have rows, and then
    /// for no more.
    fn request_row_groups(self, pruning: &Option<RowGroupFilter>, Ghost(selection): Ghost<Selection>)
        requires
            self.is_for(selection),
            selection.can_prune_with(*pruning),
        ensures
            asks_for_share(
                selection,
                self.worker_count as int,
                self.worker as int,
                self.sender.requests(),
            ),
    {
        let ghost requests = self.sender.requests();
        let ghost wanted = self.columns@;
        let RowGroupShare { sender, table, columns, worker, worker_count } = self;
        let mut sender = sender;
        let projection = Arc::new(Projection { column_indices: columns, extracts: Vec::new() });
        proof {
            projection_reads_whole_columns(&*projection);
        }
        let row_group_count = table.row_groups().len();
        for row_group in 0..row_group_count
            invariant
                row_group_count == table.rows_by_row_group().len(),
                worker < worker_count,
                *table == selection.table,
                wanted == selection.columns,
                wanted.len() > 0,
                selection.can_prune_with(*pruning),
                projected_columns(*projection) == read_columns(wanted),
                can_be_projected(*table, *projection),
                sender.plan() == plan_late_requests(*table, wanted),
                sender.requests() == requests,
                !sender.closed(),
                forall|i: int|
                    0 <= i < sender.sent().len() ==> (#[trigger] sender.sent()[i]).row_group
                        < row_group,
                forall|earlier: int|
                    0 <= earlier < row_group && earlier % (worker_count as int) == worker ==> {
                        ||| requests.contains(#[trigger] request_row_group(*table, earlier, wanted))
                        ||| holds_no_first_key(selection, earlier)
                    },
        {
            if row_group % worker_count == worker {
                let request = QueryRowGroupMetadata::new(
                    &table,
                    row_group,
                    RowSelection::All,
                    projection.clone(),
                );
                proof {
                    assert(request.request().positions =~= request_row_group(
                        *table,
                        row_group as int,
                        wanted,
                    ).positions);
                    assert(request.request() == request_row_group(*table, row_group as int, wanted));
                }
                let is_kept = match pruning {
                    Some(filter) => filter.keeps(request.get_metadata()),
                    None => true,
                };
                if is_kept && request.num_rows() > 0 {
                    sender.send(request);
                } else {
                    proof {
                        assert(holds_no_first_key(selection, row_group as int));
                    }
                }
            }
        }
        sender.close();
    }
}

/// What is sent of a range.
pub open spec fn selected_of_read_range(selection: Selection) -> spec_fn(ReadRange) -> Rows {
    selected_of_each(selection, rows_of_read_range())
}

/// Takes ranges of rows of the table, each read by the worker that its row group belongs to,
/// and sends, for each, the rows that hold allowed keys. Its worker asked for every row group
/// that belongs to it and holds an allowed key of the first filter: `requests` is all that the
/// worker reads.
pub open spec fn selects_requested_rows(
    selection: Selection,
    worker_count: int,
    worker: int,
    requests: Seq<Request>,
) -> OperatorDefinition<ReadRange, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<ReadRange>, range: ReadRange|
            {
                &&& is_range_of(range.item, selection.table, selection.columns)
                &&& has_rows_of_types(range.item, selection.column_types)
            },
        allows: |history: Seq<Taken<ReadRange, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                let taken = items_taken(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types()
                        == selection.sent_types()
                &&& rows_of_items(sent, rows_in()) == rows_of_items(
                    taken,
                    selected_of_read_range(selection),
                )
                &&& forall|i: int|
                    0 <= i < taken.len() ==> is_read_for_share(#[trigger] taken[i], worker_count)
                &&& asks_for_share(selection, worker_count, worker, requests)
            },
    }
}

/// The operator of a selective scan that asks for its row groups. It is created once the sets
/// of keys are there.
pub struct SelectRequestedRows {
    /// What is wrong, if the sets of keys could not be made. No range can be read then.
    selector: Result<RowSelector, &'static str>,
    worker_count: usize,
    selection: Ghost<Selection>,
    worker: Ghost<int>,
    /// All that the worker reads.
    requests: Ghost<Seq<Request>>,
    history: Ghost<Seq<Taken<ReadRange, RecordBatch>>>,
}

impl SelectRequestedRows {
    /// Only a worker can create one. It asks for the row groups of `share` that `pruning`
    /// keeps, or for all of them if there is none.
    pub fn create(
        selector: RowSelector,
        pruning: Option<RowGroupFilter>,
        share: RowGroupShare,
        Ghost(selection): Ghost<Selection>,
    ) -> (operator: Self)
        requires
            selector.is_valid(),
            selector.selection() == selection,
            selection.can_prune_with(pruning),
            share.is_for(selection),
        ensures
            operator.invariant(),
            operator.definition() == share.definition(selection),
            operator.history() == Seq::<Taken<ReadRange, RecordBatch>>::empty(),
    {
        let worker_count = share.worker_count;
        let ghost worker = share.worker as int;
        let ghost requests = share.sender.requests();
        share.request_row_groups(&pruning, Ghost(selection));
        let operator = SelectRequestedRows {
            selector: Ok(selector),
            worker_count,
            selection: Ghost(selection),
            worker: Ghost(worker),
            requests: Ghost(requests),
            history: Ghost(Seq::empty()),
        };
        proof {
            let history = operator.history@;
            assert(items_sent(history) =~= Seq::<RecordBatch>::empty());
            assert(items_taken(history) =~= Seq::<ReadRange>::empty());
        }
        operator
    }

    /// An operator for a worker that could not make its sets of keys. It asks for all row
    /// groups of `share`, and fails with `message` when it gets a range.
    pub fn create_failing(
        message: &'static str,
        share: RowGroupShare,
        Ghost(selection): Ghost<Selection>,
    ) -> (operator: Self)
        requires
            share.is_for(selection),
        ensures
            operator.invariant(),
            operator.definition() == share.definition(selection),
            operator.history() == Seq::<Taken<ReadRange, RecordBatch>>::empty(),
    {
        let worker_count = share.worker_count;
        let ghost worker = share.worker as int;
        let ghost requests = share.sender.requests();
        share.request_row_groups(&None, Ghost(selection));
        let operator = SelectRequestedRows {
            selector: Err(message),
            worker_count,
            selection: Ghost(selection),
            worker: Ghost(worker),
            requests: Ghost(requests),
            history: Ghost(Seq::empty()),
        };
        proof {
            let history = operator.history@;
            assert(items_sent(history) =~= Seq::<RecordBatch>::empty());
            assert(items_taken(history) =~= Seq::<ReadRange>::empty());
        }
        operator
    }
}

impl operator::UnarySpecImpl<ReadRange, RecordBatch> for SelectRequestedRows {
    closed spec fn definition(&self) -> OperatorDefinition<ReadRange, RecordBatch> {
        selects_requested_rows(
            self.selection@,
            self.worker_count as int,
            self.worker@,
            self.requests@,
        )
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.selector matches Ok(selector) ==> selector.is_valid() && selector.selection()
            == self.selection@
        &&& (selects_requested_rows(
            self.selection@,
            self.worker_count as int,
            self.worker@,
            self.requests@,
        ).allows)(self.history@, true)
    }

    closed spec fn history(&self) -> Seq<Taken<ReadRange, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<ReadRange, RecordBatch> for SelectRequestedRows {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        read: ReadRange,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        let ghost selection = self.selection@;
        let ghost taken = read;
        let WithInfo { info, item: range } = read;
        if self.worker_count == 0 || range.metadata().index() % self.worker_count != info.worker {
            return Err(
                create_error("a range was read by a worker that its row group does not belong to"),
            );
        }
        let batch = match &mut self.selector {
            Ok(selector) => selector.select(&range)?,
            Err(message) => {
                return Err(create_error(*message));
            },
        };
        let ghost mut sent = Seq::<RecordBatch>::empty();
        proof {
            assert(rows_of_items(sent, rows_in()) =~= Multiset::<Row>::empty());
        }
        if let Some(batch) = batch {
            proof {
                sent = seq![batch];
                rows_of_one_item(batch, rows_in());
            }
            sender.send(batch)?;
        }
        self.history = Ghost(before.push(Taken { item: taken, sent }));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= sent);
            taking_in_and_sending_goes_on(before, taken, sent);
            rows_of_both(items_sent(before), sent, rows_in());
            let taken_before = items_taken(before);
            assert(taken_before.push(taken).drop_last() =~= taken_before);
            assert(rows_of_items(sent, rows_in()) == selected_of_read_range(selection)(taken));
            assert(is_read_for_share(taken, self.worker_count as int));
        }
        range.decoded();
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> UnaryResult<bool> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

pub proof fn select_requested_rows_is_proved()
    ensures
        is_proved::<ReadRange, RecordBatch, SelectRequestedRows>(),
{
}

/// What the operators of all workers do, where `requests[w]` is all that worker `w` reads.
pub open spec fn selecting_definitions(
    selection: Selection,
    requests: Seq<Seq<Request>>,
) -> Seq<OperatorDefinition<ReadRange, RecordBatch>> {
    Seq::new(
        requests.len(),
        |w: int| selects_requested_rows(selection, requests.len() as int, w, requests[w]),
    )
}

/// What the selecting operators of all workers send are the rows of the table that hold allowed
/// keys.
proof fn requested_rows_arrive(
    selection: Selection,
    requests: Seq<Seq<Request>>,
    cut: Seq<Seq<ReadRange>>,
    taken: Seq<Seq<ReadRange>>,
    sent: Seq<Seq<RecordBatch>>,
    is_finished: bool,
)
    requires
        selection.is_valid(),
        has_readable_columns(selection.table.column_types(), selection.columns),
        requests.len() <= usize::MAX,
        requests.len() == 0 ==> forall|row_group: int|
            0 <= row_group < selection.table.rows_by_row_group().len()
                ==> (#[trigger] selection.table.rows_by_row_group()[row_group]).len() == 0,
        are_requests_of_row_groups(requests, selection.table, selection.columns),
        are_cut_for(cut, requests, is_finished),
        arrives_at_any_worker(cut, taken, is_finished),
        operators_can_send(selecting_definitions(selection, requests), taken, sent, is_finished),
    ensures
        have_types(sent, selection.sent_types()),
        ({
            let arrived = rows_of_items(sent.flatten_alt(), rows_in());
            let wanted = selection.selected_of(
                rows_with_columns(selection.table.rows_by_row_group(), selection.columns),
            );
            &&& arrived.subset_of(wanted)
            &&& is_finished ==> arrived == wanted
        }),
{
    let table = selection.table;
    let columns = selection.columns;
    let row_groups = table.rows_by_row_group();
    let worker_count = requests.len() as int;
    let definitions = selecting_definitions(selection, requests);
    let passes = selection.passes();
    let expressions = read_columns(selection.sent_columns);
    assert forall|w: int| 0 <= w < sent.len() implies {
        &&& rows_of_items(#[trigger] sent[w], rows_in()) == rows_of_items(
            taken[w],
            selected_of_each(selection, rows_of_read_range()),
        )
        &&& forall|i: int|
            0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).column_types()
                == selection.sent_types()
    } by {
        assert(operator_can_send(definitions[w], taken[w], sent[w], is_finished));
    }
    assert forall|w: int, i: int| 0 <= w < taken.len() && 0 <= i < taken[w].len() implies is_read_for_share(
        #[trigger] taken[w][i],
        worker_count,
    ) by {
        assert(operator_can_send(definitions[w], taken[w], sent[w], is_finished));
    }
    sent_rows_are_selected(selection, taken, sent, rows_of_read_range());
    if is_finished {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() && passes(
                pick_columns(#[trigger] row_groups[row_group][i], columns),
            ) implies requests[row_group % worker_count].contains(
            request_row_group(table, row_group, columns),
        ) by {
            let w = row_group % worker_count;
            assert(worker_count > 0);
            vstd::arithmetic::div_mod::lemma_mod_bound(row_group, worker_count);
            assert(operator_can_send(definitions[w], taken[w], sent[w], is_finished));
            assert(asks_for_share(selection, worker_count, w, requests[w]));
            let picked = pick_columns(row_groups[row_group][i], columns);
            assert(is_allowed_key(selection.key_sets[0], picked[selection.filter_columns[0] as int]));
        }
        assert(are_wanted_rows_requested(requests, table, columns, passes));
    }
    taken_rows_are_wanted_table_rows(table, columns, requests, cut, taken, passes, is_finished);
    let rows = rows_of_items(taken.flatten_alt(), rows_of_read_range());
    let all = rows_with_columns(row_groups, columns);
    assert(rows.filter(passes).subset_of(all.filter(passes)));
    fewer_rows_have_fewer_projected(rows.filter(passes), all.filter(passes), expressions);
}

/// Reads the rows of `table` that hold allowed keys, once `keys` has finished, from the row
/// groups that the workers ask for then. `ranges` and `requests` are what
/// Ranges that each arrive at the worker that read them arrive once, at some worker.
proof fn ranges_at_their_reader_arrive(
    cut: Seq<Seq<ReadRange>>,
    taken: Seq<Seq<ReadRange>>,
    is_finished: bool,
)
    requires
        arrives_at_its_worker(cut, taken, is_finished),
        forall|w: int|
            0 <= w < cut.len() ==> all_have_info(#[trigger] cut[w], Reader { worker: w as usize }),
    ensures
        arrives_at_any_worker(cut, taken, is_finished),
{
    let all = cut.flatten_alt();
    let all_taken = taken.flatten_alt();
    assert forall|range: ReadRange|
        all_taken.to_multiset().count(range) <= #[trigger] all.to_multiset().count(range) && (
        is_finished ==> all_taken.to_multiset().count(range) == all.to_multiset().count(range)) by {
        let w = range.worker();
        assert forall|other: int| 0 <= other < taken.len() && other != w implies !(
        #[trigger] taken[other]).contains(range) by {
            assert(taken[other].to_multiset().count(range) == 0);
        }
        item_is_only_in_its_list(taken, w, range);
        if 0 <= w < taken.len() {
            assert(taken[w].to_multiset().count(range) <= all.to_multiset().count(range));
        } else if all.contains(range) {
            let at = all.index_of(range);
            each_item_is_in_a_list(cut, at);
        }
    }
    assert(all_taken.to_multiset().subset_of(all.to_multiset()));
    if is_finished {
        assert(all_taken.to_multiset() =~= all.to_multiset());
    }
}

/// `read_requested_ranges` returned for the columns of `selection`; `create[w]` builds the
/// operator of worker `w` from everything that `keys` sent, with `SelectRequestedRows::create`
/// and the share of the worker. Of the rows of `project(table, columns)` that pass
/// `selection.passes()`, the chain sends the columns `selection.sent_columns`.
pub fn select_requested_rows_after<
    K: Send + Sync + 'static,
    F: FnOnce(AllSent<K>) -> SelectRequestedRows + Send + 'static,
>(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    ranges: BoxedChain<ReadRange>,
    keys: BoxedChain<K>,
    create: Vec<F>,
    selection: Ghost<Selection>,
    requests: Ghost<Seq<Seq<Request>>>,
) -> (rows: BoxedChain<RecordBatch>)
    requires
        selection@.is_valid(),
        selection@.table == **table,
        selection@.column_types == pick_columns(table.column_types(), selection@.columns),
        has_readable_columns(table.column_types(), selection@.columns),
        ranges.worker_count() == worker_count(*dispatcher),
        requests@.len() == worker_count(*dispatcher),
        are_requests_of_row_groups(requests@, **table, selection@.columns),
        requests@.len() == 0 ==> forall|row_group: int|
            0 <= row_group < table.rows_by_row_group().len()
                ==> (#[trigger] table.rows_by_row_group()[row_group]).len() == 0,
        forall|cut: Seq<Seq<ReadRange>>, is_finished: bool| #[trigger]
            ranges.can_send(cut, is_finished) ==> are_cut_for(cut, requests@, is_finished),
        keys.worker_count() == worker_count(*dispatcher),
        create.len() == worker_count(*dispatcher),
        forall|all: AllSent<K>, w: int|
            can_be_all_sent(keys, all@) && 0 <= w < create.len() ==> #[trigger] creates_after(
                create[w],
                all,
                selecting_definitions(selection@, requests@)[w],
            ),
    ensures
        rows.worker_count() == worker_count(*dispatcher),
        sends_types(rows, selection@.sent_types()),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            rows.can_send(sent, is_finished) ==> {
                let arrived = rows_of_items(sent.flatten_alt(), rows_in());
                let wanted = selection@.selected_of(
                    rows_with_columns(table.rows_by_row_group(), selection@.columns),
                );
                &&& arrived.subset_of(wanted)
                &&& is_finished ==> arrived == wanted
            },
{
    let ghost selection = selection@;
    let ghost requests = requests@;
    let ghost read = selection.columns;
    let worker_count = dispatcher.worker_count();
    let ghost definitions = selecting_definitions(selection, requests);
    let ghost definitions_after = |all: Seq<K>| definitions;
    let channels = return_to_worker_mpsc::<ReadRange>(worker_count);
    proof {
        assert forall|
            all: Seq<K>,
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
            ranges_at_their_reader_arrive(cut, taken, false);
            let range = taken[w][i];
            a_list_is_part_of_all(taken, w, i);
            assert(taken.flatten_alt().to_multiset().contains(range));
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
        }
        assert forall|cut: Seq<Seq<ReadRange>>, w: int, i: int|
            cut.len() == worker_count && ranges.can_send(cut, false) && 0 <= w < cut.len() && 0 <= i
                < cut[w].len() implies channels.can_carry(#[trigger] cut[w][i]) by {
            assert(are_cut_for(cut, requests, false));
            assert(cut[w][i].worker() == w);
        }
        select_requested_rows_is_proved();
    }
    let rows = chain_after(ranges, keys, channels, create, Ghost(definitions_after));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            rows.can_send(sent, is_finished) implies {
            let arrived = rows_of_items(sent.flatten_alt(), rows_in());
            let wanted = selection.selected_of(rows_with_columns(table.rows_by_row_group(), read));
            &&& have_types(sent, selection.sent_types())
            &&& arrived.subset_of(wanted)
            &&& is_finished ==> arrived == wanted
        } by {
            if is_before_start(sent, is_finished) {
                assert(sent.flatten_alt() =~= Seq::<RecordBatch>::empty());
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
                #[trigger] sent[w][i]).column_types() == selection.sent_types() by {
                    a_list_is_part_of_all(sent, w, i);
                }
            } else {
                let (all, cut, taken) = choose|
                    all: Seq<K>,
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
                ranges_at_their_reader_arrive(cut, taken, is_finished);
                requested_rows_arrive(selection, requests, cut, taken, sent, is_finished);
            }
        }
    }
    rows
}

} // verus!
