//! Each worker gets the sales and the returns of the brands it has, so the rows that the workers
//! make of what they got are, together, the rows that the plan makes of all sales and returns.

use super::answers::{
    answer_of, are_ids, details_of_group, find_year_before, has_answer, is_answer, sums_of_group,
    sums_row,
};
use super::chunk_rows::{
    are_right, chunk_row_is_a_row, chunk_rows_are_typed, find_chunk_of_row, kind_rows, sources_of,
};
use super::details::{has_return, is_detail_of, is_return_of};
use super::entries::EntryChunk;
use super::kind_details::{
    are_typed_dates, are_typed_items, are_typed_sales, dated_of, same_numbers_are_equal,
};
use super::read_rows::{is_read_row, is_return_row, is_sale_row};
use super::row_sets::{have_width, row_of_one_item_is_there_once};
use super::sources::{
    Query, Sources, all_details_have_year_and_ids, are_typed, details_of, find_sale_of_any_detail,
    group_without_details_is_empty, groups_with_the_same_details_are_equal, is_in_group,
    is_sale_of_detail, sale_detail_is_among_all,
};
use super::sum_details::is_answer_of_chunks;
use super::wanted::{
    Wanted, can_be_wanted, flag_of_year, has_item_of, is_date_in, is_item_with, is_row_for,
    is_wanted, is_wanted_row, items_with_one_key_have_the_same_ids, owner_of, row_has_one_owner,
};
use arrow_array::RecordBatch;
use sql_semantics::facts::arrivals::rows_of_workers_are_rows_of_items;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::channels::{WorkerIdOutputSpec, arrives_at_its_worker};
use sql_semantics::pipeline::operator::all_rows;
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// The rows of a kind: the sales of the three kinds, and then their returns.
pub open spec fn table_of_kind(tables: Sources, kind: int) -> Rows {
    if kind < 3 {
        tables.sales[kind]
    } else {
        tables.returns[kind - 3]
    }
}

/// Whether the rows have what is read of sales and of returns.
pub open spec fn are_read(tables: Sources) -> bool {
    forall|kind: int, row: Row|
        0 <= kind < 6 && #[trigger] table_of_kind(tables, kind).count(row) > 0 ==> is_read_row(
            kind,
            row,
        )
}

/// Whether the chunks are right, and have each row of the tables that is needed once.
pub open spec fn have_all_wanted(chunks: Seq<EntryChunk>, wanted: Wanted, tables: Sources) -> bool {
    &&& are_right(chunks, wanted)
    &&& forall|kind: int|
        0 <= kind < 6 ==> #[trigger] kind_rows(chunks, kind) == table_of_kind(tables, kind).filter(
            is_wanted(wanted, kind),
        )
}

/// Whether `own` are those of `chunks` that are for `worker`.
pub open spec fn are_chunks_for(own: Seq<EntryChunk>, chunks: Seq<EntryChunk>, worker: int) -> bool {
    &&& forall|i: int|
        0 <= i < own.len() ==> (#[trigger] own[i]).owner == worker && chunks.contains(own[i])
    &&& forall|i: int|
        0 <= i < chunks.len() && (#[trigger] chunks[i]).owner == worker ==> own.contains(chunks[i])
}

/// Sales and returns that have what is read of them have what the plan needs of them.
pub proof fn read_tables_are_typed(query: Query, tables: Sources)
    requires
        are_read(tables),
        are_typed_items(query.wanted.items),
        are_typed_dates(query.wanted.dates),
    ensures
        are_typed(query, tables),
{
    assert forall|kind: int| 0 <= kind < 3 implies are_typed_sales(#[trigger] tables.sales[kind])
        && have_width(tables.returns[kind], 4) by {
        assert forall|sale: Row| #[trigger] tables.sales[kind].count(sale) > 0 implies is_sale_row(
            sale,
        ) by {
            assert(table_of_kind(tables, kind).count(sale) > 0);
            assert(is_read_row(kind, sale));
        }
        assert forall|returned: Row| #[trigger]
            tables.returns[kind].count(returned) > 0 implies returned.len() == 4 by {
            assert(table_of_kind(tables, kind + 3).count(returned) > 0);
            assert(is_read_row(kind + 3, returned));
        }
    }
}

/// A row of a chunk that is right is one that the worker of the chunk needs.
proof fn chunk_row_is_for_its_owner(chunk: EntryChunk, wanted: Wanted, j: int)
    requires
        chunk.is_right(wanted),
        0 <= j < chunk.rows@.len(),
    ensures
        is_row_for(wanted, chunk.kind as int, chunk.owner as int, chunk.rows@[j]),
        wanted.has_one_per_key(),
{
    let entry = chunk.entries@[j];
    assert(is_row_for(wanted, chunk.kind as int, chunk.owner as int, chunk.rows@[j]));
}

/// What one worker got of everything that was sent.
pub ghost struct Routed {
    pub query: Query,
    /// The sales and returns of the tables.
    pub tables: Sources,
    /// All chunks.
    pub chunks: Seq<EntryChunk>,
    /// The chunks of the worker.
    pub own: Seq<EntryChunk>,
    pub worker: int,
}

impl Routed {
    pub open spec fn is_right(self) -> bool {
        &&& have_all_wanted(self.chunks, self.query.wanted, self.tables)
        &&& are_chunks_for(self.own, self.chunks, self.worker)
        &&& are_read(self.tables)
        &&& are_typed_items(self.query.wanted.items)
        &&& are_typed_dates(self.query.wanted.dates)
        &&& self.query.wanted.years.len() == 2
    }

    /// What the worker has of the tables.
    pub open spec fn own_sources(self) -> Sources {
        sources_of(self.own)
    }

    /// The details of the plan.
    pub open spec fn details(self) -> Rows {
        details_of(self.query, self.tables)
    }

    /// The details that the plan would make of what the worker has.
    pub open spec fn own_details(self) -> Rows {
        details_of(self.query, sources_of(self.own))
    }

    /// The chunks of the worker are right.
    proof fn own_chunks_are_right(self)
        requires
            self.is_right(),
        ensures
            are_right(self.own, self.query.wanted),
    {
        broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
        assert forall|c: int| 0 <= c < self.own.len() implies (#[trigger] self.own[c]).is_right(
            self.query.wanted,
        ) by {
            let i = self.chunks.index_of(self.own[c]);
            assert(self.chunks[i].is_right(self.query.wanted));
        }
    }

    /// A row that the worker needs is in one of its chunks.
    proof fn needed_row_arrives(self, kind: int, row: Row)
        requires
            self.is_right(),
            0 <= kind < 6,
            table_of_kind(self.tables, kind).count(row) > 0,
            is_row_for(self.query.wanted, kind, self.worker, row),
        ensures
            kind_rows(self.own, kind).count(row) > 0,
    {
        broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
        let wanted = self.query.wanted;
        row_has_one_owner(wanted, kind, self.worker, row);
        assert(is_wanted(wanted, kind)(row));
        assert(kind_rows(self.chunks, kind).count(row) > 0);
        let (c, j) = find_chunk_of_row(self.chunks, kind, row);
        assert(self.chunks[c].is_right(wanted));
        chunk_row_is_for_its_owner(self.chunks[c], wanted, j);
        assert(self.chunks[c].owner == self.worker);
        let i = self.own.index_of(self.chunks[c]);
        chunk_row_is_a_row(self.own, i, j);
    }

    /// A row in a chunk of the worker is a row of the tables that the worker needs.
    proof fn arrived_row_is_needed(self, kind: int, row: Row)
        requires
            self.is_right(),
            0 <= kind < 6,
            kind_rows(self.own, kind).count(row) > 0,
        ensures
            table_of_kind(self.tables, kind).count(row) > 0,
            is_row_for(self.query.wanted, kind, self.worker, row),
            self.query.wanted.has_one_per_key(),
    {
        broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
        let wanted = self.query.wanted;
        let (c, j) = find_chunk_of_row(self.own, kind, row);
        let i = self.chunks.index_of(self.own[c]);
        assert(self.chunks[i].is_right(wanted));
        chunk_row_is_for_its_owner(self.chunks[i], wanted, j);
        chunk_row_is_a_row(self.chunks, i, j);
        assert(kind_rows(self.chunks, kind).count(row) > 0);
    }

    /// What the worker has of the tables are the rows of its chunks.
    proof fn own_sources_are_rows_of_chunks(self, kind: int)
        requires
            0 <= kind < 3,
        ensures
            self.own_sources().sales[kind] == kind_rows(self.own, kind),
            self.own_sources().returns[kind] == kind_rows(self.own, kind + 3),
    {
    }

    /// The tables and what the worker has of them have what the plan reads.
    proof fn sources_are_typed(self)
        requires
            self.is_right(),
        ensures
            are_typed(self.query, self.tables),
            are_typed(self.query, self.own_sources()),
            have_width(self.details(), 7),
            have_width(self.own_details(), 7),
    {
        self.own_chunks_are_right();
        chunk_rows_are_typed(self.query, self.own);
        read_tables_are_typed(self.query, self.tables);
        all_details_have_year_and_ids(self.query, self.tables);
        all_details_have_year_and_ids(self.query, self.own_sources());
    }

    /// A return of a sale that the worker needs is in the tables if and only if the worker
    /// has it.
    proof fn return_of_a_sale_is_with_its_worker(self, kind: int, sale: Row, dated: Row, returned: Row)
        requires
            self.is_right(),
            0 <= kind < 3,
            self.tables.sales[kind].count(sale) > 0,
            has_item_of(self.query.wanted, sale[0], self.worker),
            dated[0] == sale[0],
            dated[1] == sale[2],
            is_return_of(dated, returned),
        ensures
            (self.tables.returns[kind].count(returned) > 0) == (self.own_sources().returns[kind].count(
                returned,
            ) > 0),
    {
        assert(self.own_sources().returns[kind] == kind_rows(self.own, kind + 3));
        if self.tables.returns[kind].count(returned) > 0 {
            assert(table_of_kind(self.tables, kind).count(sale) > 0);
            assert(is_read_row(kind, sale));
            assert(table_of_kind(self.tables, kind + 3).count(returned) > 0);
            assert(is_read_row(kind + 3, returned));
            assert(is_sale_row(sale) && is_return_row(returned));
            same_numbers_are_equal(sale[2], returned[0]);
            same_numbers_are_equal(sale[0], returned[1]);
            assert(is_row_for(self.query.wanted, kind + 3, self.worker, returned));
            self.needed_row_arrives(kind + 3, returned);
        }
        if kind_rows(self.own, kind + 3).count(returned) > 0 {
            self.arrived_row_is_needed(kind + 3, returned);
        }
    }

    /// A sale that the worker needs has the same details with the returns that the worker has
    /// as with all returns.
    proof fn sale_has_the_same_details(self, kind: int, sale: Row, dated: Row, detail: Row)
        requires
            self.is_right(),
            0 <= kind < 3,
            self.tables.sales[kind].count(sale) > 0,
            has_item_of(self.query.wanted, sale[0], self.worker),
            dated[0] == sale[0],
            dated[1] == sale[2],
        ensures
            is_detail_of(
                detail,
                dated,
                self.tables.returns[kind],
                self.query.no_quantities[kind],
                self.query.no_amounts[kind],
            ) == is_detail_of(
                detail,
                dated,
                self.own_sources().returns[kind],
                self.query.no_quantities[kind],
                self.query.no_amounts[kind],
            ),
    {
        let all = self.tables.returns[kind];
        let own = self.own_sources().returns[kind];
        assert forall|returned: Row|
            #![trigger all.count(returned)]
            #![trigger own.count(returned)]
            is_return_of(dated, returned) implies (all.count(returned) > 0) == (own.count(returned)
            > 0) by {
            self.return_of_a_sale_is_with_its_worker(kind, sale, dated, returned);
        }
        assert(has_return(dated, all) == has_return(dated, own));
    }

    /// The worker that has four ids has each detail of the plan with them.
    proof fn detail_of_all_is_with_the_worker(self, detail: Row)
        requires
            self.is_right(),
            flag_of_year(detail[0], self.query.wanted.years) is Some,
            are_ids(detail.subrange(1, 5)),
            owner_of(detail.subrange(1, 5), self.query.wanted.worker_count) == self.worker,
            self.details().count(detail) > 0,
        ensures
            self.own_details().count(detail) > 0,
    {
        hide(is_detail_of);
        hide(dated_of);
        hide(are_typed);
        hide(details_of);
        hide(sources_of);
        hide(have_all_wanted);
        hide(are_chunks_for);
        hide(are_read);
        hide(kind_rows);
        let query = self.query;
        let wanted = query.wanted;
        let ids = detail.subrange(1, 5);
        let flag = flag_of_year(detail[0], wanted.years)->Some_0;
        self.sources_are_typed();
        let (kind, sale) = find_sale_of_any_detail(query, self.tables, detail);
        assert(is_sale_of_detail(query, self.tables, kind, sale, detail));
        let dated = dated_of(sale, ids, wanted.years[flag]);
        assert(dated[0] == sale[0] && dated[1] == sale[2]) by {
            reveal(dated_of);
        }
        assert(is_item_with(wanted.items, wanted.category, sale[0], ids));
        assert(has_item_of(wanted, sale[0], self.worker));
        assert(is_date_in(wanted.dates, wanted.years, sale[1], flag));
        assert(can_be_wanted(wanted, kind, sale));
        assert(is_row_for(wanted, kind, self.worker, sale));
        assert(table_of_kind(self.tables, kind).count(sale) > 0);
        self.needed_row_arrives(kind, sale);
        self.own_sources_are_rows_of_chunks(kind);
        self.sale_has_the_same_details(kind, sale, dated, detail);
        sale_detail_is_among_all(query, self.own_sources(), kind, sale, ids, flag, detail);
    }

    /// A detail that a worker has is one of the plan, from a sale that the worker needs.
    proof fn detail_of_the_worker_is_of_all(self, detail: Row) -> (sale: Row)
        requires
            self.is_right(),
            flag_of_year(detail[0], self.query.wanted.years) is Some,
            self.own_details().count(detail) > 0,
        ensures
            self.details().count(detail) > 0,
            has_item_of(self.query.wanted, sale[0], self.worker),
            is_item_with(
                self.query.wanted.items,
                self.query.wanted.category,
                sale[0],
                detail.subrange(1, 5),
            ),
            self.query.wanted.has_one_per_key(),
    {
        hide(is_detail_of);
        hide(dated_of);
        hide(are_typed);
        hide(details_of);
        hide(sources_of);
        hide(have_all_wanted);
        hide(are_chunks_for);
        hide(are_read);
        hide(kind_rows);
        let query = self.query;
        let wanted = query.wanted;
        let ids = detail.subrange(1, 5);
        let flag = flag_of_year(detail[0], wanted.years)->Some_0;
        self.sources_are_typed();
        let (kind, sale) = find_sale_of_any_detail(query, self.own_sources(), detail);
        assert(is_sale_of_detail(query, self.own_sources(), kind, sale, detail));
        let dated = dated_of(sale, ids, wanted.years[flag]);
        assert(dated[0] == sale[0] && dated[1] == sale[2]) by {
            reveal(dated_of);
        }
        self.own_sources_are_rows_of_chunks(kind);
        self.arrived_row_is_needed(kind, sale);
        assert(has_item_of(wanted, sale[0], self.worker));
        assert(table_of_kind(self.tables, kind).count(sale) > 0);
        self.sale_has_the_same_details(kind, sale, dated, detail);
        sale_detail_is_among_all(query, self.tables, kind, sale, ids, flag, detail);
        sale
    }

    /// The worker that has four ids has the details with them of all sales, and no others.
    proof fn worker_has_the_details_of_its_ids(self, detail: Row)
        requires
            self.is_right(),
            flag_of_year(detail[0], self.query.wanted.years) is Some,
            are_ids(detail.subrange(1, 5)),
            owner_of(detail.subrange(1, 5), self.query.wanted.worker_count) == self.worker,
        ensures
            (self.details().count(detail) > 0) == (self.own_details().count(detail) > 0),
    {
        if self.details().count(detail) > 0 {
            self.detail_of_all_is_with_the_worker(detail);
        }
        if self.own_details().count(detail) > 0 {
            self.detail_of_the_worker_is_of_all(detail);
        }
    }

    /// A worker has no details with ids that another worker has.
    proof fn other_worker_has_no_details(self, detail: Row)
        requires
            self.is_right(),
            flag_of_year(detail[0], self.query.wanted.years) is Some,
            are_ids(detail.subrange(1, 5)),
            owner_of(detail.subrange(1, 5), self.query.wanted.worker_count) != self.worker,
        ensures
            self.own_details().count(detail) == 0,
    {
        let wanted = self.query.wanted;
        let ids = detail.subrange(1, 5);
        if self.own_details().count(detail) > 0 {
            let sale = self.detail_of_the_worker_is_of_all(detail);
            let own_ids = choose|own_ids: Seq<Value>| #[trigger]
                is_item_with(wanted.items, wanted.category, sale[0], own_ids) && are_ids(own_ids)
                    && owner_of(own_ids, wanted.worker_count) == self.worker;
            items_with_one_key_have_the_same_ids(
                wanted.items,
                wanted.category,
                sale[0],
                ids,
                own_ids,
            );
        }
    }

    /// The details of a year and four ids that the worker of the ids has are those of the plan.
    proof fn worker_has_the_groups_of_its_ids(self, flag: int, ids: Seq<Value>)
        requires
            self.is_right(),
            0 <= flag < 2,
            self.query.wanted.years[flag] is Integer,
            are_ids(ids),
            owner_of(ids, self.query.wanted.worker_count) == self.worker,
        ensures
            details_of_group(self.own_details(), self.query.wanted.years[flag], ids)
                == details_of_group(self.details(), self.query.wanted.years[flag], ids),
    {
        let year = self.query.wanted.years[flag];
        self.sources_are_typed();
        assert forall|detail: Row| #[trigger] is_in_group(detail, year, ids) implies (
        self.own_details().count(detail) > 0 <==> self.details().count(detail) > 0) by {
            self.worker_has_the_details_of_its_ids(detail);
        }
        groups_with_the_same_details_are_equal(self.own_details(), self.details(), year, ids);
    }

    /// A worker has no details of a year and four ids that another worker has.
    proof fn other_worker_has_no_group(self, flag: int, ids: Seq<Value>)
        requires
            self.is_right(),
            0 <= flag < 2,
            self.query.wanted.years[flag] is Integer,
            are_ids(ids),
            owner_of(ids, self.query.wanted.worker_count) != self.worker,
        ensures
            details_of_group(self.own_details(), self.query.wanted.years[flag], ids).len() == 0,
    {
        let year = self.query.wanted.years[flag];
        self.sources_are_typed();
        assert forall|detail: Row| #[trigger] is_in_group(detail, year, ids) implies self.own_details().count(
            detail,
        ) == 0 by {
            self.other_worker_has_no_details(detail);
        }
        group_without_details_is_empty(self.own_details(), year, ids);
    }

    /// The rows that the plan would make of what a worker has are the rows of the plan with
    /// ids that the worker has.
    pub proof fn worker_has_the_answers_of_its_ids(self, row: Row)
        requires
            self.is_right(),
            self.query.wanted.years[1] == find_year_before(self.query.wanted.years[0]),
        ensures
            is_answer(
                self.own_details(),
                self.query.wanted.years[0],
                self.query.wanted.years[1],
                self.query.bound,
                row,
            ) == (is_answer(
                self.details(),
                self.query.wanted.years[0],
                self.query.wanted.years[1],
                self.query.bound,
                row,
            ) && owner_of(row.subrange(2, 6), self.query.wanted.worker_count) == self.worker),
    {
        let (later, earlier) = (self.query.wanted.years[0], self.query.wanted.years[1]);
        let ids = row.subrange(2, 6);
        if are_ids(ids) && later is Integer {
            assert(earlier is Integer);
            if owner_of(ids, self.query.wanted.worker_count) == self.worker {
                self.worker_has_the_groups_of_its_ids(0, ids);
                self.worker_has_the_groups_of_its_ids(1, ids);
                assert(sums_of_group(self.own_details(), later, ids) == sums_of_group(
                    self.details(),
                    later,
                    ids,
                ));
                assert(sums_of_group(self.own_details(), earlier, ids) == sums_of_group(
                    self.details(),
                    earlier,
                    ids,
                ));
                assert(sums_row(self.own_details(), later, ids) == sums_row(
                    self.details(),
                    later,
                    ids,
                ));
                assert(sums_row(self.own_details(), earlier, ids) == sums_row(
                    self.details(),
                    earlier,
                    ids,
                ));
                assert(answer_of(self.own_details(), later, earlier, ids) == answer_of(
                    self.details(),
                    later,
                    earlier,
                    ids,
                ));
            } else {
                self.other_worker_has_no_group(0, ids);
            }
        }
    }
}

/// What a worker received are the chunks for it.
proof fn received_chunks_are_for_the_worker(
    sent: Seq<Seq<EntryChunk>>,
    received: Seq<Seq<EntryChunk>>,
    worker: int,
)
    requires
        arrives_at_its_worker(sent, received, true),
        0 <= worker < received.len(),
    ensures
        are_chunks_for(received[worker], sent.flatten_alt(), worker),
{
    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
    let own = received[worker];
    let chunks = sent.flatten_alt();
    let sent_to_it = chunks.to_multiset().filter(|chunk: EntryChunk| chunk.worker() == worker);
    assert(own.to_multiset() == sent_to_it);
    assert forall|i: int| 0 <= i < own.len() implies (#[trigger] own[i]).owner == worker
        && chunks.contains(own[i]) by {
        assert(own.to_multiset().count(own[i]) > 0);
        assert(sent_to_it.count(own[i]) > 0);
        assert(chunks.to_multiset().count(own[i]) > 0);
    }
    assert forall|i: int| 0 <= i < chunks.len() && (#[trigger] chunks[i]).owner
        == worker implies own.contains(chunks[i]) by {
        assert(chunks.to_multiset().count(chunks[i]) > 0);
        assert(sent_to_it.count(chunks[i]) > 0);
        assert(own.to_multiset().count(chunks[i]) > 0);
    }
}

/// A worker that sends the rows that the plan would make of the chunks it received sends each
/// row of the plan with ids that it has once, and no other rows.
proof fn worker_sends_its_answers_once(
    query: Query,
    tables: Sources,
    sent: Seq<Seq<EntryChunk>>,
    received: Seq<Seq<EntryChunk>>,
    answers: Rows,
    worker: int,
    row: Row,
)
    requires
        have_all_wanted(sent.flatten_alt(), query.wanted, tables),
        are_read(tables),
        are_typed_items(query.wanted.items),
        are_typed_dates(query.wanted.dates),
        query.wanted.years.len() == 2,
        query.wanted.years[1] == find_year_before(query.wanted.years[0]),
        arrives_at_its_worker(sent, received, true),
        0 <= worker < received.len(),
        is_answer_of_chunks(answers, query, received[worker]),
    ensures
        answers.count(row) == if is_answer(
            details_of(query, tables),
            query.wanted.years[0],
            query.wanted.years[1],
            query.bound,
            row,
        ) && owner_of(row.subrange(2, 6), query.wanted.worker_count) == worker {
            1nat
        } else {
            0
        },
{
    let routed = Routed { query, tables, chunks: sent.flatten_alt(), own: received[worker], worker };
    received_chunks_are_for_the_worker(sent, received, worker);
    routed.worker_has_the_answers_of_its_ids(row);
}

/// Four ids have one of the workers.
proof fn owner_is_a_worker(ids: Seq<Value>, worker_count: int)
    requires
        worker_count > 0,
    ensures
        0 <= owner_of(ids, worker_count) < worker_count,
{
    vstd::arithmetic::div_mod::lemma_mod_bound(
        super::wanted::mix_ids(
            ids[0]->Integer_0 as i32,
            ids[1]->Integer_0 as i32,
            ids[2]->Integer_0 as i32,
            ids[3]->Integer_0 as i32,
        ),
        worker_count,
    );
}

/// A row that one worker sends once if it is to be sent, and that no other worker sends, is
/// among the rows of all workers once if it is to be sent.
proof fn row_of_one_worker_is_sent_once(
    answers: Seq<Seq<RecordBatch>>,
    row: Row,
    is_sent: bool,
    owner: int,
)
    requires
        0 <= owner < answers.len(),
        forall|w: int|
            0 <= w < answers.len() ==> all_rows(#[trigger] answers[w]).to_multiset().count(row)
                == if is_sent && owner == w {
                1nat
            } else {
                0
            },
    ensures
        rows_of_workers(answers).count(row) == if is_sent {
            1nat
        } else {
            0
        },
{
    let rows_of = |batches: Seq<RecordBatch>| all_rows(batches).to_multiset();
    rows_of_workers_are_rows_of_items(answers);
    row_of_one_item_is_there_once(answers, rows_of, row);
    if is_sent {
        assert(rows_of(answers[owner]).count(row) > 0);
    }
}

/// If every worker sends the rows that the plan would make of the chunks it received, then
/// the workers send each row of the plan once.
pub proof fn workers_send_each_answer_once(
    query: Query,
    tables: Sources,
    sent: Seq<Seq<EntryChunk>>,
    received: Seq<Seq<EntryChunk>>,
    answers: Seq<Seq<RecordBatch>>,
    row: Row,
)
    requires
        have_all_wanted(sent.flatten_alt(), query.wanted, tables),
        are_read(tables),
        are_typed_items(query.wanted.items),
        are_typed_dates(query.wanted.dates),
        query.wanted.years.len() == 2,
        query.wanted.years[1] == find_year_before(query.wanted.years[0]),
        arrives_at_its_worker(sent, received, true),
        received.len() == answers.len() == query.wanted.worker_count,
        query.wanted.worker_count > 0,
        forall|w: int|
            0 <= w < answers.len() ==> is_answer_of_chunks(
                all_rows(#[trigger] answers[w]).to_multiset(),
                query,
                received[w],
            ),
    ensures
        rows_of_workers(answers).count(row) == if is_answer(
            details_of(query, tables),
            query.wanted.years[0],
            query.wanted.years[1],
            query.bound,
            row,
        ) {
            1nat
        } else {
            0
        },
{
    hide(is_answer);
    hide(is_answer_of_chunks);
    hide(have_all_wanted);
    hide(are_read);
    hide(arrives_at_its_worker);
    hide(details_of);
    hide(owner_of);
    let (later, earlier) = (query.wanted.years[0], query.wanted.years[1]);
    let details = details_of(query, tables);
    let worker_count = query.wanted.worker_count;
    let owner = owner_of(row.subrange(2, 6), worker_count);
    let is_one = is_answer(details, later, earlier, query.bound, row);
    assert forall|w: int| 0 <= w < answers.len() implies all_rows(
        #[trigger] answers[w],
    ).to_multiset().count(row) == if is_one && owner == w {
        1nat
    } else {
        0
    } by {
        worker_sends_its_answers_once(
            query,
            tables,
            sent,
            received,
            all_rows(answers[w]).to_multiset(),
            w,
            row,
        );
    }
    owner_is_a_worker(row.subrange(2, 6), worker_count);
    row_of_one_worker_is_sent_once(answers, row, is_one, owner);
}

} // verus!
