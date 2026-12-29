//! The operator that adds up the rows of the row groups that one worker reads.

use super::model::Partial;
use super::model::accepts_constant_batch;
use super::model::accepts_table;
use super::model::is_one_of;
use super::model::is_scan_request;
use super::model::is_share_of;
use super::model::pick_one_more;
use super::model::picked_rows;
use super::model::picked_rows_agree;
use super::model::rows_summed;
use super::model::scan_request;
use super::model::scanned_columns;
use super::model::share_rows;
use super::row_group::RowSums;
use arrow_array::RecordBatch;
use dispatch::Built;
use dispatch::OperatorBuildContext;
use dispatch::OperatorIO;
use dispatch::Projection;
use dispatch::Sender;
use dispatch::Unary;
use dispatch::UnaryError;
use dispatch::UnaryFactory;
use dispatch::UnaryResult;
use dispatch::WorkStatus;
use parquet_engine::DecodeRange;
use parquet_engine::DecompressedPage;
use parquet_engine::ParquetTable;
use parquet_engine::QueryRowGroupMetadata;
use parquet_engine::RangeCutter;
use parquet_engine::RangeCutterFactory;
use parquet_engine::RowSelection;
use planner::types::Type;
use sql_semantics::facts::arrivals::a_list_is_part_of_all;
use sql_semantics::facts::arrivals::each_item_is_in_a_list;
use sql_semantics::facts::arrivals::sending_goes_on;
use sql_semantics::facts::arrivals::taking_in_and_sending_goes_on;
use sql_semantics::facts::arrivals::taking_in_goes_on;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::facts::row_bags::rows_of_one_item;
use sql_semantics::facts::whole_columns::projection_reads_whole_columns;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::channels::WorkerIdOutputSpec;
use sql_semantics::pipeline::collected_items::CollectedItems;
use sql_semantics::pipeline::collected_items::all_was_collected;
use sql_semantics::pipeline::column_value::ColumnValue;
use sql_semantics::pipeline::column_value::Days;
use sql_semantics::pipeline::column_value::Decimal;
use sql_semantics::pipeline::column_value::has_scale;
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::OperatorDefinition;
use sql_semantics::pipeline::operator::SenderSpec;
use sql_semantics::pipeline::operator::Taken;
use sql_semantics::pipeline::operator::UnaryFactorySpec;
use sql_semantics::pipeline::operator::UnarySpec;
use sql_semantics::pipeline::operator::builds;
use sql_semantics::pipeline::operator::can_finish;
use sql_semantics::pipeline::operator::can_say_ready;
use sql_semantics::pipeline::operator::continue_history;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::operator::is_continued;
use sql_semantics::pipeline::operator::is_proved;
use sql_semantics::pipeline::operator::items_sent;
use sql_semantics::pipeline::operator::items_taken;
use sql_semantics::pipeline::operator::nothing_was_sent;
use sql_semantics::pipeline::operator::sent_between;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::scan::parquet_table::can_be_projected;
use sql_semantics::scan::parquet_table::can_be_scanned;
use sql_semantics::scan::parquet_table::projected_columns;
use sql_semantics::scan::request_injector::RequestPlan;
use sql_semantics::scan::request_injector::RequestSender;
use sql_semantics::scan::scan_operators::PageOfRequest;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::scan_operators::are_same_page;
use sql_semantics::scan::scan_operators::cuts_requests;
use sql_semantics::scan::scan_operators::have_all_pages;
use sql_semantics::scan::scan_operators::range_cutter_is_proved;
use sql_semantics::scan::scan_operators::requests_of_pages;
use sql_semantics::scan::scan_operators::rows_of_range;
use sql_semantics::scan::scan_operators::rows_of_ranges;
use sql_semantics::scan::table_reads::ReadRequest;
use sql_semantics::scan::table_reads::Request;
use sql_semantics::scan::table_reads::RequestedRow;
use sql_semantics::scan::table_reads::can_be_read;
use sql_semantics::scan::table_reads::is_from_table;
use sql_semantics::scan::table_reads::passing_rows_arrive_once;
use sql_semantics::scan::table_reads::selected_positions;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::evaluate_each;
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::value::Row;
use sql_semantics::sql::value::Rows;
use sql_semantics::sql::value::Value;
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The requests that a scan of the table takes: none from the start, and later those for all
/// rows of a row group.
pub open spec fn scan_plan(table: ParquetTable) -> RequestPlan {
    RequestPlan {
        table,
        initial_requests: Seq::empty(),
        can_follow: |request: Request| is_scan_request(table, request),
    }
}

/// What the operator of one worker sums up.
pub ghost struct Summing {
    pub table: ParquetTable,
    pub constants: Row,
    pub worker: int,
    pub worker_count: int,
    /// All that the worker reads until the query ends.
    pub requests: Seq<Request>,
}

impl Summing {
    pub open spec fn is_consistent(self) -> bool {
        &&& 0 <= self.worker < self.worker_count
        &&& accepts_table(self.table)
        &&& forall|request: Request| #[trigger]
            self.requests.contains(request) ==> is_scan_request(self.table, request) && can_be_read(
                request,
            )
    }

    /// Whether `pages` are all pages of all that the worker reads.
    pub open spec fn has_all_pages(self, pages: Seq<DecompressedPage>) -> bool {
        &&& have_all_pages(pages)
        &&& forall|request: Request|
            self.requests.contains(request) ==> #[trigger] requests_of_pages(pages).contains(request)
    }

    /// Takes the pages that the worker read, and sends the sums of its row groups once, at the
    /// end.
    pub open spec fn definition(self) -> OperatorDefinition<DecompressedPage, Partial> {
        OperatorDefinition {
            accepts: |earlier: Seq<DecompressedPage>, page: DecompressedPage|
                {
                    &&& page.worker() == self.worker
                    &&& self.requests.contains(page.request())
                    &&& forall|i: int|
                        0 <= i < earlier.len() ==> (#[trigger] earlier[i]).worker() == self.worker
                            && !are_same_page(earlier[i], page)
                },
            allows: |history: Seq<Taken<DecompressedPage, Partial>>, is_finished: bool|
                {
                    let sent = items_sent(history);
                    &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(self.constants)
                    &&& is_finished && self.has_all_pages(items_taken(history)) ==> rows_of_items(
                        sent,
                        rows_summed(),
                    ) == share_rows(
                        self.table.rows_by_row_group(),
                        self.constants,
                        self.worker,
                        self.worker_count,
                    )
                },
        }
    }
}

/// Whether `range` has the first row of `request`.
pub open spec fn is_first_range(range: DecodeRange, request: Request) -> bool {
    &&& range.request() == request
    &&& range.first_row() == 0
    &&& range.requested_rows().len() > 0
}

/// Whether `done` are the row groups of the worker whose first row is in one of `ranges`.
pub open spec fn are_ranges_summed(summing: Summing, ranges: Seq<DecodeRange>, done: Set<int>) -> bool {
    let table = summing.table.rows_by_row_group();
    &&& forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).first_row() >= 0
    &&& forall|row_group: int| #[trigger]
        done.contains(row_group) ==> {
            &&& 0 <= row_group < table.len()
            &&& row_group % summing.worker_count == summing.worker
            &&& exists|i: int|
                0 <= i < ranges.len() && is_first_range(
                    #[trigger] ranges[i],
                    scan_request(summing.table, row_group),
                )
        }
    &&& forall|i: int|
        0 <= i < ranges.len() && is_first_range(#[trigger] ranges[i], ranges[i].request())
            && ranges[i].request().row_group % summing.worker_count == summing.worker ==> done.contains(
            ranges[i].request().row_group,
        )
}

/// The row that a range has at `i`, as one of its request.
spec fn row_of_range(range: DecodeRange, i: int) -> RequestedRow {
    RequestedRow { request: range.request(), index: range.first_row() + i, row: range.requested_rows()[i] }
}

/// A row of a range is among the rows of all ranges.
proof fn range_rows_are_among_all(ranges: Seq<DecodeRange>, r: int, i: int)
    requires
        0 <= r < ranges.len(),
        0 <= i < ranges[r].requested_rows().len(),
    ensures
        rows_of_ranges(ranges).to_multiset().count(row_of_range(ranges[r], i)) > 0,
{
    let lists = ranges.map_values(|range: DecodeRange| rows_of_range(range));
    assert(lists[r][i] == row_of_range(ranges[r], i));
    a_list_is_part_of_all(lists, r, i);
}

/// What is in two lists is there twice.
proof fn item_of_two_lists_is_there_twice<T>(lists: Seq<Seq<T>>, first: int, second: int, item: T)
    requires
        0 <= first < second < lists.len(),
        lists[first].contains(item),
        lists[second].contains(item),
    ensures
        lists.flatten_alt().to_multiset().count(item) >= 2,
    decreases lists.len(),
{
    let earlier = lists.drop_last();
    vstd::seq_lib::lemma_multiset_commutative(earlier.flatten_alt(), lists.last());
    assert(lists.flatten_alt() == earlier.flatten_alt() + lists.last());
    if second == lists.len() - 1 {
        let i = lists[first].index_of(item);
        a_list_is_part_of_all(earlier, first, i);
        assert(earlier.flatten_alt().to_multiset().count(item) > 0);
        assert(lists.last().to_multiset().count(item) > 0);
    } else {
        item_of_two_lists_is_there_twice(earlier, first, second, item);
    }
}

/// The first row of a request is in one range only.
proof fn first_row_is_in_one_range(
    ranges: Seq<DecodeRange>,
    requests: Seq<Request>,
    conditions: Seq<Expression>,
    first: int,
    second: int,
)
    requires
        passing_rows_arrive_once(rows_of_ranges(ranges).to_multiset(), requests, conditions, false),
        0 <= first < second < ranges.len(),
        is_first_range(ranges[first], ranges[second].request()),
    ensures
        !is_first_range(ranges[second], ranges[second].request()),
{
    if is_first_range(ranges[second], ranges[second].request()) {
        let rows = rows_of_ranges(ranges).to_multiset();
        let (row, other) = (row_of_range(ranges[first], 0), row_of_range(ranges[second], 0));
        range_rows_are_among_all(ranges, first, 0);
        range_rows_are_among_all(ranges, second, 0);
        assert(is_from_table(row) && is_from_table(other));
        assert(row == other);
        let lists = ranges.map_values(|range: DecodeRange| rows_of_range(range));
        assert(lists[first][0] == row);
        assert(lists[second][0] == row);
        item_of_two_lists_is_there_twice(lists, first, second, row);
    }
}

/// Adds up the rows of the row groups that one worker reads, straight from their pages.
pub struct Summer {
    table: Arc<ParquetTable>,
    constants: RecordBatch,
    requests: RequestSender,
    worker: usize,
    worker_count: usize,
    cutter: RangeCutter,
    allocator: SlabAllocator,
    sums: RowSums,
    /// Whether the row groups of the worker were requested.
    has_requested: bool,
    has_pages: bool,
    /// Whether the sums were sent, or there is nothing to send.
    is_done: bool,
    summing: Ghost<Summing>,
    history: Ghost<Seq<Taken<DecompressedPage, Partial>>>,
    /// The row groups that were added up.
    done: Ghost<Set<int>>,
}

impl Summer {
    pub closed spec fn wrapped(&self) -> RangeCutter {
        self.cutter
    }

    pub closed spec fn has_finished(&self) -> bool {
        self.is_done
    }

    /// Adds up the row groups whose first row is in one of `collected`, which the range cutter
    /// sent after `ranges`.
    fn add_ranges(
        sums: &mut RowSums,
        allocator: &mut SlabAllocator,
        collected: Vec<DecodeRange>,
        worker: usize,
        worker_count: usize,
        summing: Ghost<Summing>,
        pages: Ghost<Seq<DecompressedPage>>,
        ranges: Ghost<Seq<DecodeRange>>,
        done: Ghost<Set<int>>,
    ) -> (result: Result<Ghost<Set<int>>, UnaryError>)
        requires
            summing@.is_consistent(),
            worker == summing@.worker,
            worker_count == summing@.worker_count,
            old(sums).is_valid(),
            old(sums).constants@ == summing@.constants,
            old(sums).table@ == summing@.table,
            old(sums).rows@ == picked_rows(
                summing@.table.rows_by_row_group(),
                summing@.constants,
                is_one_of(done@),
                summing@.table.rows_by_row_group().len() as int,
            ),
            are_ranges_summed(summing@, ranges@, done@),
            forall|i: int| 0 <= i < pages@.len() ==> summing@.requests.contains((#[trigger] pages@[i]).request()),
            passing_rows_arrive_once(
                rows_of_ranges(ranges@ + collected@).to_multiset(),
                requests_of_pages(pages@),
                Seq::empty(),
                false,
            ),
        ensures
            result matches Ok(all_done) ==> {
                &&& final(sums).is_valid()
                &&& final(sums).constants@ == summing@.constants
                &&& final(sums).table@ == summing@.table
                &&& final(sums).rows@ == picked_rows(
                    summing@.table.rows_by_row_group(),
                    summing@.constants,
                    is_one_of(all_done@),
                    summing@.table.rows_by_row_group().len() as int,
                )
                &&& are_ranges_summed(summing@, ranges@ + collected@, all_done@)
            },
    {
        let ghost table = summing@.table.rows_by_row_group();
        let ghost all = ranges@ + collected@;
        let ghost mut all_done = done@;
        proof {
            assert(all.take(ranges@.len() as int) =~= ranges@);
        }
        for range in iter: collected
            invariant
                iter.seq() == collected@,
                all == ranges@ + collected@,
                table == summing@.table.rows_by_row_group(),
                summing@.is_consistent(),
                worker == summing@.worker,
                worker_count == summing@.worker_count,
                sums.is_valid(),
                sums.constants@ == summing@.constants,
                sums.table@ == summing@.table,
                sums.rows@ == picked_rows(table, summing@.constants, is_one_of(all_done), table.len() as int),
                are_ranges_summed(summing@, all.take(ranges@.len() + iter.index()), all_done),
                forall|i: int|
                    0 <= i < pages@.len() ==> summing@.requests.contains((#[trigger] pages@[i]).request()),
                passing_rows_arrive_once(
                    rows_of_ranges(all).to_multiset(),
                    requests_of_pages(pages@),
                    Seq::empty(),
                    false,
                ),
        {
            let ghost place = ranges@.len() + iter.index();
            let ghost before = all.take(place);
            let ghost after = all.take(place + 1);
            let ghost done_before = all_done;
            let rows = range.rows_of_request();
            let row_group = range.metadata().index();
            proof {
                assert(all[place] == range);
                assert(after =~= before.push(range));
            }
            if rows.start == 0 && rows.end > 0 && row_group % worker_count == worker {
                proof {
                    let request = range.request();
                    assert(is_first_range(range, request));
                    range_rows_are_among_all(all, place, 0);
                    let row = row_of_range(range, 0);
                    assert(requests_of_pages(pages@).contains(row.request));
                    let page = requests_of_pages(pages@).index_of(request);
                    assert(pages@[page].request() == request);
                    assert(summing@.requests.contains(request));
                    assert(is_scan_request(summing@.table, request));
                    assert(can_be_read(request));
                    if all_done.contains(row_group as int) {
                        let first = choose|i: int|
                            0 <= i < before.len() && is_first_range(
                                #[trigger] before[i],
                                scan_request(summing@.table, row_group as int),
                            );
                        assert(before[first] == all[first]);
                        first_row_is_in_one_range(
                            all,
                            requests_of_pages(pages@),
                            Seq::empty(),
                            first,
                            place,
                        );
                    }
                }
                sums.add_row_group(allocator, &range)?;
                proof {
                    pick_one_more(
                        table,
                        summing@.constants,
                        done_before,
                        row_group as int,
                        table.len() as int,
                    );
                    all_done = done_before.insert(row_group as int);
                    assert forall|other: int| #[trigger] all_done.contains(other) implies {
                        &&& 0 <= other < table.len()
                        &&& other % summing@.worker_count == summing@.worker
                        &&& exists|i: int|
                            0 <= i < after.len() && is_first_range(
                                #[trigger] after[i],
                                scan_request(summing@.table, other),
                            )
                    } by {
                        if other == row_group {
                            assert(is_first_range(after[place], scan_request(summing@.table, other)));
                        } else {
                            let i = choose|i: int|
                                0 <= i < before.len() && is_first_range(
                                    #[trigger] before[i],
                                    scan_request(summing@.table, other),
                                );
                            assert(after[i] == before[i]);
                        }
                    }
                }
            } else {
                proof {
                    assert forall|other: int| #[trigger] all_done.contains(other) implies exists|i: int|
                        0 <= i < after.len() && is_first_range(
                            #[trigger] after[i],
                            scan_request(summing@.table, other),
                        ) by {
                        let i = choose|i: int|
                            0 <= i < before.len() && is_first_range(
                                #[trigger] before[i],
                                scan_request(summing@.table, other),
                            );
                        assert(after[i] == before[i]);
                    }
                }
            }
            proof {
                assert forall|i: int| 0 <= i < after.len() implies (#[trigger] after[i]).first_row() >= 0 by {
                    if i < place {
                        assert(after[i] == before[i]);
                    }
                }
                assert forall|i: int|
                    0 <= i < after.len() && is_first_range(#[trigger] after[i], after[i].request())
                        && after[i].request().row_group % summing@.worker_count
                        == summing@.worker implies all_done.contains(after[i].request().row_group) by {
                    if i < place {
                        assert(after[i] == before[i]);
                    }
                }
            }
            range.decoded();
        }
        proof {
            assert(all.take(all.len() as int) =~= all);
        }
        Ok(Ghost(all_done))
    }

    /// Requests the row groups of the worker, which are one in every `worker_count`.
    fn request_rows(&mut self) -> (result: Result<(), UnaryError>)
        requires
            old(self).invariant(),
            !old(self).has_requested,
            !old(self).is_done,
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).summing@ == old(self).summing@
                &&& final(self).history@ == old(self).history@
                &&& final(self).cutter == old(self).cutter
            },
    {
        let ghost summing = self.summing@;
        let ghost table = summing.table.rows_by_row_group();
        let ghost constants = self.constants.rows()[0];
        let dates = self.constants.read_column::<Days>(0);
        let Some(last_day) = dates.read(0) else {
            return Err(create_error("the last day that counts is NULL"));
        };
        let wide = self.constants.cast_column(1, Type::Decimal { precision: 38, scale: 2 })?;
        let wide = wide.cast_column(2, Type::Decimal { precision: 38, scale: 2 })?;
        let discount_bases = wide.read_column::<Decimal>(1);
        let Some(one_for_discount) = discount_bases.read(0) else {
            return Err(create_error("what the discount is subtracted from is NULL"));
        };
        let tax_bases = wide.read_column::<Decimal>(2);
        let Some(one_for_tax) = tax_bases.read(0) else {
            return Err(create_error("what the tax is added to is NULL"));
        };
        proof {
            assert(wide.rows() == self.constants.rows());
            assert(constants[0] == Value::Date(last_day.0 as int));
            assert(has_scale(constants, 1, 2) && has_scale(constants, 2, 2));
            assert(constants[1] == one_for_discount.sql_value());
            assert(constants[2] == one_for_tax.sql_value());
        }
        self.sums.start(last_day.0, one_for_discount.digits, one_for_tax.digits, Ghost(constants))?;
        let row_group_count = self.table.row_groups().len();
        let columns: Vec<usize> = vec![4, 5, 6, 7, 8, 9, 10];
        let projection = Arc::new(Projection { column_indices: columns, extracts: Vec::new() });
        proof {
            assert(projection.column_indices@ =~= scanned_columns());
            projection_reads_whole_columns(&*projection);
            let types = self.table.column_types();
            assert forall|i: int| 0 <= i < scanned_columns().len() implies (#[trigger] scanned_columns()[i])
                < types.len() && can_be_scanned(types[scanned_columns()[i] as int]) by {
                assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5 || i == 6);
            }
            assert(can_be_projected(*self.table, *projection));
        }
        let mut row_group: usize = 0;
        while row_group < row_group_count
            invariant
                row_group <= row_group_count == table.len(),
                summing.is_consistent(),
                summing.table == *self.table,
                table == summing.table.rows_by_row_group(),
                summing.worker == self.worker,
                summing.worker_count == self.worker_count,
                projected_columns(*projection) == read_columns(scanned_columns()),
                can_be_projected(*self.table, *projection),
                self.requests.plan() == scan_plan(summing.table),
                self.requests.requests() == summing.requests,
                !self.requests.closed(),
                forall|i: int|
                    0 <= i < self.requests.sent().len() ==> (#[trigger] self.requests.sent()[i]).row_group
                        < row_group,
                forall|other: int|
                    0 <= other < row_group && other % summing.worker_count == summing.worker
                        && table[other].len() > 0 ==> summing.requests.contains(
                        #[trigger] scan_request(summing.table, other),
                    ),
            decreases row_group_count - row_group,
        {
            if row_group % self.worker_count == self.worker {
                let request = QueryRowGroupMetadata::new(
                    &self.table,
                    row_group,
                    RowSelection::All,
                    projection.clone(),
                );
                if request.num_rows() > 0 {
                    proof {
                        let asked = request.request();
                        assert(asked == scan_request(summing.table, row_group as int));
                        assert(asked.positions =~= Seq::new(table[row_group as int].len(), |position: int| position));
                        assert(asked.columns.len() == 7);
                        assert(can_be_read(asked));
                        assert(is_scan_request(summing.table, asked));
                        if self.requests.sent().contains(asked) {
                            let i = self.requests.sent().index_of(asked);
                            assert(self.requests.sent()[i].row_group < row_group);
                        }
                    }
                    self.requests.send(request);
                }
            }
            row_group = row_group + 1;
        }
        self.requests.close();
        self.has_requested = true;
        proof {
            nothing_is_picked(table, summing.constants, table.len() as int);
        }
        Ok(())
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
    {
    }

    /// Once the range cutter has sent all ranges, the sums that were sent are those of all row
    /// groups of the worker.
    proof fn finished_sums_are_right(&self)
        requires
            self.invariant(),
            self.is_done,
            self.history@.len() == 0 || (self.cutter.definition().allows)(self.cutter.history(), true),
        ensures
            (self.definition().allows)(self.history(), true),
    {
        let summing = self.summing@;
        let table = summing.table.rows_by_row_group();
        let pages = items_taken(self.history@);
        let sent = items_sent(self.history@);
        let ranges = items_sent(self.cutter.history());
        let is_own = is_share_of(summing.worker, summing.worker_count);
        if summing.has_all_pages(pages) {
            if self.history@.len() == 0 {
                assert(pages =~= Seq::empty());
                assert forall|row_group: int| 0 <= row_group < table.len() implies !is_own(row_group) || (
                #[trigger] table[row_group]).len() == 0 by {
                    if is_own(row_group) && table[row_group].len() > 0 {
                        let request = scan_request(summing.table, row_group);
                        assert(summing.requests.contains(request));
                        assert(requests_of_pages(pages).contains(request));
                    }
                }
                picked_rows_agree(table, summing.constants, is_own, is_one_of(Set::empty()), table.len() as int);
                nothing_is_picked(table, summing.constants, table.len() as int);
                assert(sent =~= Seq::empty());
            } else {
                rows_of_one_item(sent[0], rows_summed());
                assert(sent =~= seq![sent[0]]);
                assert forall|row_group: int| 0 <= row_group < table.len() implies is_own(row_group)
                    == is_one_of(self.done@)(row_group) || (#[trigger] table[row_group]).len() == 0 by {
                    if is_own(row_group) && table[row_group].len() > 0 && !self.done@.contains(row_group) {
                        let request = scan_request(summing.table, row_group);
                        assert(summing.requests.contains(request));
                        assert(requests_of_pages(pages).contains(request));
                        let row = RequestedRow {
                            request,
                            index: 0,
                            row: evaluate_each(request.columns, table[row_group][0]),
                        };
                        assert(request.positions =~= Seq::new(table[row_group].len(), |position: int| position));
                        assert(is_from_table(row));
                        assert(passes_all(Seq::<Expression>::empty(), table[row_group][0]));
                        let all_rows = rows_of_ranges(ranges);
                        assert(all_rows.to_multiset().count(row) == 1);
                        assert(all_rows.contains(row));
                        let lists = ranges.map_values(|range: DecodeRange| rows_of_range(range));
                        each_item_is_in_a_list(lists, all_rows.index_of(row));
                        let (r, i) = choose|r: int, i: int|
                            0 <= r < lists.len() && 0 <= i < lists[r].len() && #[trigger] lists[r][i] == row;
                        assert(lists[r][i] == row_of_range(ranges[r], i));
                        assert(ranges[r].first_row() >= 0);
                        assert(is_first_range(ranges[r], ranges[r].request()));
                    }
                }
                picked_rows_agree(table, summing.constants, is_own, is_one_of(self.done@), table.len() as int);
            }
        }
    }
}

/// No row group gives no rows.
proof fn nothing_is_picked(table: Seq<Seq<Row>>, constants: Row, count: int)
    ensures
        picked_rows(table, constants, is_one_of(Set::empty()), count) == Multiset::<Row>::empty(),
    decreases count,
{
    if count > 0 {
        nothing_is_picked(table, constants, count - 1);
    }
}

impl operator::UnarySpecImpl<DecompressedPage, Partial> for Summer {
    closed spec fn definition(&self) -> OperatorDefinition<DecompressedPage, Partial> {
        self.summing@.definition()
    }

    closed spec fn invariant(&self) -> bool {
        let summing = self.summing@;
        let table = summing.table.rows_by_row_group();
        let pages = items_taken(self.history@);
        let sent = items_sent(self.history@);
        let ranges = items_sent(self.cutter.history());
        let summed = picked_rows(table, summing.constants, is_one_of(self.done@), table.len() as int);
        &&& summing.is_consistent()
        &&& summing.table == *self.table
        &&& summing.worker == self.worker
        &&& summing.worker_count == self.worker_count
        &&& accepts_constant_batch(self.constants)
        &&& summing.constants == self.constants.rows()[0]
        &&& self.requests.requests() == summing.requests
        &&& self.requests.plan() == scan_plan(summing.table)
        &&& self.cutter.invariant()
        &&& self.cutter.definition() == cuts_requests(Seq::<Expression>::empty())
        &&& items_taken(self.cutter.history()) == pages
        &&& self.has_pages == (self.history@.len() > 0)
        &&& forall|i: int| 0 <= i < pages.len() ==> summing.requests.contains((#[trigger] pages[i]).request())
        &&& are_ranges_summed(summing, ranges, self.done@)
        &&& self.sums.table@ == summing.table
        &&& if self.is_done {
            &&& self.has_requested
            &&& if self.history@.len() == 0 {
                sent == Seq::<Partial>::empty()
            } else {
                sent.len() == 1 && sent[0].is_right(summing.constants) && sent[0].rows@ == summed
            }
        } else {
            &&& sent == Seq::<Partial>::empty()
            &&& if self.has_requested {
                &&& self.sums.is_valid()
                &&& self.sums.constants@ == summing.constants
                &&& self.sums.rows@ == summed
            } else {
                &&& self.sums.is_fresh()
                &&& self.history@.len() == 0
                &&& self.done@ == Set::<int>::empty()
            }
        }
        &&& if self.has_requested {
            forall|row_group: int|
                0 <= row_group < table.len() && row_group % summing.worker_count == summing.worker
                    && table[row_group].len() > 0 ==> summing.requests.contains(
                    #[trigger] scan_request(summing.table, row_group),
                )
        } else {
            self.requests.sent() == Seq::<Request>::empty() && !self.requests.closed()
        }
    }

    closed spec fn history(&self) -> Seq<Taken<DecompressedPage, Partial>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.cutter.is_ready()
    }
}

impl Unary<DecompressedPage, Partial> for Summer {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            can_say_ready::<DecompressedPage, DecodeRange, RangeCutter>(
                old(self).wrapped(),
                is_ready,
                final(self).wrapped(),
            ),
    {
        self.cutter.ready_for_more_work()
    }

    fn consume(
        &mut self,
        page: DecompressedPage,
        sender: &mut dyn Sender<Partial>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        if !self.has_requested || self.is_done {
            return Err(create_error("a page came before its rows were requested, or after the sums were sent"));
        }
        let ghost earlier = self.history@;
        let ghost pages = items_taken(earlier);
        let ghost cut = self.cutter.history();
        let mut collected = CollectedItems { items: Vec::new() };
        self.cutter.consume(page, &mut collected, io)?;
        proof {
            all_was_collected(collected.items@);
            taking_in_and_sending_goes_on(cut, page, collected.items@);
            taking_in_goes_on(earlier, page);
            range_cutter_is_proved();
            assert((self.cutter.definition().allows)(self.cutter.history(), false));
            assert forall|i: int| 0 <= i < pages.push(page).len() implies self.summing@.requests.contains(
                (#[trigger] pages.push(page)[i]).request(),
            ) by {
                if i < pages.len() {
                    assert(pages.push(page)[i] == pages[i]);
                }
            }
        }
        let all_done = Self::add_ranges(
            &mut self.sums,
            &mut self.allocator,
            collected.items,
            self.worker,
            self.worker_count,
            Ghost(self.summing@),
            Ghost(pages.push(page)),
            Ghost(items_sent(cut)),
            Ghost(self.done@),
        )?;
        self.done = all_done;
        self.has_pages = true;
        self.history = Ghost(earlier.push(Taken { item: page, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn run(&mut self, sender: &mut dyn Sender<Partial>, io: &mut OperatorIO) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_done {
            return Ok(WorkStatus::Pending);
        }
        if !self.has_requested {
            self.request_rows()?;
            return Ok(WorkStatus::Ran);
        }
        let ghost pages = items_taken(self.history@);
        let ghost cut = self.cutter.history();
        let mut collected = CollectedItems { items: Vec::new() };
        let status = self.cutter.run(&mut collected, io)?;
        proof {
            all_was_collected(collected.items@);
            if cut.len() > 0 {
                sending_goes_on(cut, collected.items@);
            } else {
                assert(items_sent(cut) + collected.items@ =~= items_sent(cut));
            }
            range_cutter_is_proved();
            assert((self.cutter.definition().allows)(self.cutter.history(), false));
        }
        let all_done = Self::add_ranges(
            &mut self.sums,
            &mut self.allocator,
            collected.items,
            self.worker,
            self.worker_count,
            Ghost(self.summing@),
            Ghost(pages),
            Ghost(items_sent(cut)),
            Ghost(self.done@),
        )?;
        self.done = all_done;
        Ok(status)
    }

    fn finish(&mut self, sender: &mut dyn Sender<Partial>) -> (result: UnaryResult<bool>)
        ensures
            result is Ok ==> final(self).history().len() == 0 || can_finish::<
                DecompressedPage,
                DecodeRange,
                RangeCutter,
            >(old(self).wrapped(), result, final(self).wrapped()),
            result == Ok::<bool, UnaryError>(true) ==> final(self).has_finished(),
    {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if !self.has_requested || self.is_done {
            return Err(create_error("the rows were not requested, or the sums were sent before"));
        }
        if !self.has_pages {
            self.is_done = true;
            proof {
                assert(items_sent(self.history@) =~= Seq::empty());
            }
            return Ok(true);
        }
        let ghost earlier = self.history@;
        let ghost sent_before = sender.sent();
        let ghost pages = items_taken(earlier);
        let ghost cut = self.cutter.history();
        let mut collected = CollectedItems { items: Vec::new() };
        let is_done = self.cutter.finish(&mut collected)?;
        proof {
            all_was_collected(collected.items@);
            assert(cut.len() > 0) by {
                if cut.len() == 0 {
                    assert(items_taken(cut) =~= Seq::empty());
                }
            }
            sending_goes_on(cut, collected.items@);
            range_cutter_is_proved();
            assert((self.cutter.definition().allows)(self.cutter.history(), false));
        }
        let all_done = Self::add_ranges(
            &mut self.sums,
            &mut self.allocator,
            collected.items,
            self.worker,
            self.worker_count,
            Ghost(self.summing@),
            Ghost(pages),
            Ghost(items_sent(cut)),
            Ghost(self.done@),
        )?;
        self.done = all_done;
        if is_done {
            let ghost rows = self.sums.rows@;
            let groups = self.sums.take_groups();
            let partial = Partial { groups, rows: Ghost(rows) };
            sender.send(partial)?;
            self.is_done = true;
            self.history = Ghost(continue_history(earlier, seq![partial]));
            proof {
                assert(sent_between(sent_before, sender.sent()) =~= seq![partial]);
                sending_goes_on(earlier, seq![partial]);
                assert(items_sent(self.history@) =~= seq![partial]);
            }
        }
        Ok(is_done)
    }
}

pub proof fn summer_is_proved()
    ensures
        is_proved::<DecompressedPage, Partial, Summer>(),
{
    range_cutter_is_proved();
    assert forall|operator: Summer|
        #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {
        operator.sends_what_is_defined();
    }
    assert forall|operator: Summer|
        #![trigger (operator.definition().allows)(operator.history(), true)]
        operator.invariant() && operator.is_done && (operator.history@.len() == 0 || (
        operator.cutter.definition().allows)(operator.cutter.history(), true)) implies (
    operator.definition().allows)(operator.history(), true) by {
        operator.finished_sums_are_right();
    }
}

/// Creates the operator of one worker, on that worker.
pub struct SummerFactory {
    pub table: Arc<ParquetTable>,
    pub constants: RecordBatch,
    pub requests: RequestSender,
    pub worker: usize,
    pub worker_count: usize,
    pub cutter: RangeCutterFactory,
    pub summing: Ghost<Summing>,
}

impl operator::UnaryFactorySpecImpl<DecompressedPage, Partial> for SummerFactory {
    open spec fn definition(&self) -> OperatorDefinition<DecompressedPage, Partial> {
        self.summing@.definition()
    }

    #[verifier::prophetic]
    open spec fn can_build(&self) -> bool {
        let summing = self.summing@;
        &&& builds(self.cutter, cuts_requests(Seq::<Expression>::empty()))
        &&& summing.is_consistent()
        &&& summing.table == *self.table
        &&& summing.worker == self.worker
        &&& summing.worker_count == self.worker_count
        &&& accepts_constant_batch(self.constants)
        &&& summing.constants == self.constants.rows()[0]
        &&& self.requests.requests() == summing.requests
        &&& self.requests.plan() == scan_plan(summing.table)
        &&& self.requests.sent() == Seq::<Request>::empty()
        &&& !self.requests.closed()
    }
}

impl UnaryFactory<DecompressedPage, Partial> for SummerFactory {
    type Unary = Summer;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<Summer> {
        let Built { inner, evictor } = self.cutter.build_unary(context);
        let summer = Summer {
            table: self.table,
            constants: self.constants,
            requests: self.requests,
            worker: self.worker,
            worker_count: self.worker_count,
            cutter: inner,
            allocator: SlabAllocator::new(false),
            sums: RowSums::new(Ghost(self.summing@.table)),
            has_requested: false,
            has_pages: false,
            is_done: false,
            summing: self.summing,
            history: Ghost(Seq::empty()),
            done: Ghost(Set::empty()),
        };
        proof {
            assert(items_taken(summer.history@) =~= Seq::empty());
            assert(items_sent(summer.history@) =~= Seq::empty());
            assert(items_taken(summer.cutter.history()) =~= Seq::empty());
            assert(items_sent(summer.cutter.history()) =~= Seq::empty());
        }
        Built { inner: summer, evictor }
    }
}

} // verus!
