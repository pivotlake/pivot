//! The whole query around [`FilterColumnsFirst`]: `SELECT * FROM table WHERE
//! column = constant`.

use super::filter_columns_first::{FilterColumnsFirst, FilterRequested, ReadFor};
#[cfg(verus_only)]
use super::filter_columns_first::{is_first_request, owed, requested_rows};
use super::integer_equals::IntegerEquals;
use crate::batch::Batch;
#[cfg(verus_only)]
use crate::batch::has_columns;
#[cfg(verus_only)]
use crate::row_bags::{add_all, put_one_in, restrict_bags, split_in_two};
#[cfg(verus_only)]
use crate::step::all_rows;
use crate::step::{Sender, StepError, WithInfo};
use crate::table_reads::{ReadRequest, RowSelection, Table};
#[cfg(verus_only)]
use crate::table_reads::{ReadRows, TableReads};
#[cfg(verus_only)]
use crate::value::{Row, Rows};
#[cfg(verus_only)]
use crate::verified_operator::OperatorDefinition;
use crate::verified_operator::VerifiedOperator;
use crate::verified_query::VerifiedQuery;
#[cfg(verus_only)]
use crate::verified_query::{
    QueryDefinition, accepts_table, requests_of_worker, rows_of_workers, table_rows,
};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::map::group_map_lemmas,
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    vstd::set::group_set_lemmas,
};

pub struct FilterQuery {
    pub query: IntegerEquals,
}

/// The bags of the requests handed to the first `worker_count` workers.
spec fn bags_of_first_workers(
    bags: Map<ReadFor, Rows>,
    worker_of: spec_fn(ReadFor) -> int,
    worker_count: int,
) -> Map<ReadFor, Rows> {
    restrict_bags(bags, |info: ReadFor| worker_of(info) < worker_count)
}

/// What the workers send is what is owed for the requests handed to them.
proof fn workers_send_what_is_owed<B: Batch>(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    worker_of: spec_fn(ReadFor) -> int,
    sent: Seq<Seq<B>>,
)
    requires
        forall|info: ReadFor| #[trigger]
            all.pending.contains_key(info) ==> 0 <= worker_of(info),
        forall|worker: int|
            0 <= worker < sent.len() ==> all_rows(#[trigger] sent[worker]).to_multiset()
                == add_all(owed(query, requests_of_worker(all, worker_of, worker))),
    ensures
        rows_of_workers(sent) == add_all(
            bags_of_first_workers(owed(query, all), worker_of, sent.len() as int),
        ),
    decreases sent.len(),
{
    let bags = owed(query, all);
    let up_to_last = bags_of_first_workers(bags, worker_of, sent.len() as int);
    if sent.len() == 0 {
        assert(up_to_last.dom() =~= Set::empty());
    } else {
        let last = sent.len() - 1;
        let earlier = sent.drop_last();
        assert forall|worker: int| 0 <= worker < earlier.len() implies all_rows(
            #[trigger] earlier[worker],
        ).to_multiset() == add_all(owed(query, requests_of_worker(all, worker_of, worker))) by {
            assert(earlier[worker] == sent[worker]);
        }
        workers_send_what_is_owed(query, all, worker_of, earlier);
        let is_earlier = |info: ReadFor| worker_of(info) < last;
        split_in_two(up_to_last, is_earlier);
        assert(restrict_bags(up_to_last, is_earlier) =~= bags_of_first_workers(
            bags,
            worker_of,
            last,
        ));
        assert(restrict_bags(up_to_last, |info: ReadFor| !is_earlier(info)) =~= owed(
            query,
            requests_of_worker(all, worker_of, last),
        ));
        assert(sent.last() == sent[last]);
    }
}

/// What is owed once the filtered column of the first row groups was requested.
spec fn covers_row_groups(
    query: IntegerEquals,
    reads: TableReads<ReadFor>,
    row_group_count: int,
) -> bool {
    &&& forall|info: ReadFor| #[trigger]
        reads.pending.contains_key(info) ==> {
            &&& is_first_request(query, reads.table, info, reads.pending[info])
            &&& reads.pending[info].row_group < row_group_count
        }
    &&& add_all(owed(query, reads)) == query.expected_output(
        table_rows(reads.table.take(row_group_count)),
    )
}

/// The filtered column of one more row group is requested, or it has no rows.
proof fn covers_one_more(
    query: IntegerEquals,
    reads: TableReads<ReadFor>,
    row_group: usize,
    request: Option<WithInfo<ReadFor, ReadRequest>>,
)
    requires
        accepts_table(query, reads.table),
        row_group < reads.table.len(),
        reads.table[row_group as int].len() <= u32::MAX,
        covers_row_groups(query, reads, row_group as int),
        match request {
            Some(request) => {
                &&& reads.table[row_group as int].len() > 0
                &&& request.info == (ReadFor::FilteredColumn { row_group })
                &&& request.item.row_group == row_group
                &&& request.item.columns@ == seq![query.column]
                &&& request.item.selection is All
            },
            None => reads.table[row_group as int].len() == 0,
        },
    ensures
        match request {
            Some(request) => {
                &&& reads.can_read(request)
                &&& covers_row_groups(
                    query,
                    reads.after_read_requested(request),
                    row_group + 1,
                )
            },
            None => covers_row_groups(query, reads, row_group + 1),
        },
{
    let rows = reads.table[row_group as int];
    let earlier = table_rows(reads.table.take(row_group as int));
    assert(reads.table.take(row_group + 1).drop_last() =~= reads.table.take(row_group as int));
    assert(table_rows(reads.table.take(row_group + 1)) == earlier.add(rows.to_multiset()));
    assert(query.expected_output(earlier.add(rows.to_multiset())) =~= query.expected_output(
        earlier,
    ).add(query.expected_output(rows.to_multiset())));
    if let Some(request) = request {
        let after = reads.after_read_requested(request);
        let info = request.info;
        assert(requested_rows(after.table, after.pending[info]) =~= rows);
        let bag = query.expected_output(rows.to_multiset());
        assert(!reads.pending.contains_key(info));
        assert(owed(query, after) =~= owed(query, reads).insert(info, bag));
        put_one_in(owed(query, reads), info, bag);
        assert(add_all(owed(query, after)) =~= query.expected_output(earlier).add(bag));
        assert forall|row: int| 0 <= row < rows.len() implies has_columns(
            #[trigger] rows[row],
            seq![query.column],
        ) by {
            assert(query.accepts(reads.table[row_group as int][row]));
        }
    } else {
        assert(rows.to_multiset() =~= Multiset::empty());
        assert(earlier.add(rows.to_multiset()) =~= earlier);
    }
}

impl<B: Batch> VerifiedQuery<IntegerEquals, ReadFor, B> for FilterQuery {
    type Definition = FilterRequested;

    type Operator = FilterColumnsFirst<B>;

    open spec fn query(&self) -> IntegerEquals {
        self.query
    }

    open spec fn operator_definition(&self) -> FilterRequested {
        FilterRequested { query: self.query }
    }

    closed spec fn are_first_requests(&self, all: TableReads<ReadFor>) -> bool {
        covers_row_groups(self.query, all, all.table.len() as int)
    }

    fn create_operator(&self) -> FilterColumnsFirst<B> {
        let IntegerEquals { column, constant, column_count } = self.query;
        FilterColumnsFirst::create(
            FilterRequested { query: IntegerEquals { column, constant, column_count } },
        )
    }

    fn send_first_requests<T: Table, I: Sender<WithInfo<ReadFor, ReadRequest>>>(
        &self,
        table: &T,
        injector: &mut I,
    ) -> Result<(), StepError> {
        let ghost none = TableReads::<ReadFor>::none(table.row_groups());
        let row_group_count = table.count_row_groups();
        let mut row_group: usize = 0;
        proof {
            assert(owed(self.query, none).dom() =~= Set::empty());
            assert(none.table.take(0) =~= Seq::empty());
            assert(self.query.expected_output(Multiset::empty()) =~= Multiset::empty());
            assert(injector.sent() =~= Seq::empty());
        }
        while row_group < row_group_count
            invariant
                row_group <= row_group_count == table.row_groups().len(),
                none == TableReads::<ReadFor>::none(table.row_groups()),
                accepts_table(self.query, none.table),
                none.can_read_all(injector.sent()),
                none.after_all_requested(injector.sent()).table == none.table,
                covers_row_groups(
                    self.query,
                    none.after_all_requested(injector.sent()),
                    row_group as int,
                ),
            decreases row_group_count - row_group,
        {
            let ghost sent = injector.sent();
            let ghost reads = none.after_all_requested(sent);
            if table.count_rows(row_group) > 0 {
                let columns = vec![self.query.column];
                let request = WithInfo {
                    info: ReadFor::FilteredColumn { row_group },
                    item: ReadRequest { row_group, columns, selection: RowSelection::All },
                };
                proof {
                    assert(columns@ =~= seq![self.query.column]);
                    covers_one_more(self.query, reads, row_group, Some(request));
                    assert(sent.push(request).drop_last() =~= sent);
                }
                injector.send(request)?;
            } else {
                proof {
                    covers_one_more(self.query, reads, row_group, None);
                }
            }
            row_group += 1;
        }
        Ok(())
    }

    proof fn every_worker_can_start(
        &self,
        all: TableReads<ReadFor>,
        worker_of: spec_fn(ReadFor) -> int,
        worker: int,
    ) {
    }

    proof fn workers_send_the_answer(
        &self,
        all: TableReads<ReadFor>,
        worker_of: spec_fn(ReadFor) -> int,
        sent: Seq<Seq<B>>,
    ) {
        workers_send_what_is_owed(self.query, all, worker_of, sent);
        assert(bags_of_first_workers(owed(self.query, all), worker_of, sent.len() as int)
            =~= owed(self.query, all));
        assert(all.table.take(all.table.len() as int) =~= all.table);
    }
}

} // verus!
