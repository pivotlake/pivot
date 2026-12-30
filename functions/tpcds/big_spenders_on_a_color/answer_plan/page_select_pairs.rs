//! The selective scan of `page_select_for_plan` with a test of two keys together.
//!
//! A plan can join a large table with two small ones and compare those two with each other
//! later. A row can then have a key of each of them and still be a part of no row of the
//! result, because the two do not belong together. The scan is given the pairs that do, as one
//! number for each (`combine`). It tests the pair of a row right after its two filters, before
//! any other column is read. Different pairs can have the same number, so the scan can send a
//! row whose pair does not belong together: `rows_with_keys_and_pairs` says exactly which rows
//! it sends.

use super::kit_rows::sends_exactly;
use super::page_key_chains::{
    are_equal, ends_after, has_run_to_its_end, is_equal_to_a_key, keys_in_column,
};
use super::page_select_for_plan::{
    all_columns, copy_numbers, copy_types, has_key_of_no_row, key_sets_of,
    reading_all_columns_changes_nothing,
};
use super::page_key_tables::{KeyTables, are_all_tables_of, have_keys_once, list_keys_once};
use super::page_prune_row_groups::{
    KeyGap, KeyRange, leave_out_row_groups_in_gaps, leave_out_row_groups_without_a_key,
    publish_gaps,
};
use super::page_requested_ranges::{ReadRange, plan_late_requests, read_requested_ranges};
use super::page_select_requested::{
    RowGroupShare, SelectRequestedRows, select_requested_rows_after, selecting_definitions,
};
use super::page_select_rows::{
    AllowedKeys, KeyFlags, PairOfFilters, PairTest, RowSelector, Selection, are_filters_for,
    combined_value, is_allowed_key,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::{ParquetTable, RowGroupFilter};
use planner::types::Type;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::arrivals::rows_of_workers_are_rows_of_batches;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{BoxedChain, Chain, sends_types, worker_count};
use sql_semantics::pipeline::chain_after::{AllSent, can_be_all_sent, creates_after};
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or};
use sql_semantics::pipeline::operator::{Taken, UnarySpec};
use sql_semantics::query::{rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns, has_types, rows_have_their_types};
use sql_semantics::scan::request_injector::RequestSender;
use sql_semantics::scan::table_reads::Request;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{evaluate_each, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether a selection has the sets of keys of chains: the last one has the combined numbers of
/// the allowed pairs, and the others have the keys of the filters.
spec fn has_sets_of_keys(
    selection: Selection,
    pair: PairOfFilters,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
) -> bool {
    &&& key_rows.len() == key_columns.len() > 0
    &&& selection.key_sets == key_sets_of(key_rows.drop_last(), key_columns.drop_last())
    &&& selection.pair == Some(
        PairTest {
            first: pair.first as int,
            second: pair.second as int,
            factor: pair.factor as int,
            keys: keys_in_column(key_rows.last(), key_columns.last() as int),
        },
    )
}

/// Whether a row of the scan is missing: one of its filter columns is equal to the key of no
/// row of the chain of that filter, or the combined number of the two columns of the pair is
/// equal to the key of no row of the last chain.
pub open spec fn has_no_key_or_pair(
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
    filter_columns: Seq<usize>,
    pair: PairOfFilters,
) -> spec_fn(Row) -> bool {
    |row: Row|
        has_key_of_no_row(key_rows.drop_last(), key_columns.drop_last(), filter_columns)(row)
            || !is_equal_to_a_key(
            combined_value(
                row[filter_columns[pair.first as int] as int],
                row[filter_columns[pair.second as int] as int],
                pair.factor as int,
            ),
            key_rows.last(),
            key_columns.last() as int,
        )
}

/// The rows of a scan that have a key of every filter and an allowed pair.
pub open spec fn rows_with_keys_and_pairs(
    all: Rows,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
    filter_columns: Seq<usize>,
    pair: PairOfFilters,
) -> Rows {
    all.filter(|row: Row| !has_no_key_or_pair(key_rows, key_columns, filter_columns, pair)(row))
}

/// What the scan does: it reads `columns` of `table`, keeps the rows with a key of every
/// filter and an allowed pair, and sends all the columns.
spec fn selection_with_pairs(
    table: &ParquetTable,
    columns: Seq<usize>,
    filter_columns: Seq<usize>,
    pair: PairOfFilters,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
) -> Selection {
    Selection {
        table: *table,
        columns,
        column_types: pick_columns(table.column_types(), columns),
        filter_columns,
        key_sets: key_sets_of(key_rows.drop_last(), key_columns.drop_last()),
        sent_columns: all_columns(columns.len()),
        pair: Some(
            PairTest {
                first: pair.first as int,
                second: pair.second as int,
                factor: pair.factor as int,
                keys: keys_in_column(key_rows.last(), key_columns.last() as int),
            },
        ),
    }
}

/// What the scan sends of the rows of the table.
proof fn rows_with_pairs_are_selected(
    table: &ParquetTable,
    columns: Seq<usize>,
    filter_columns: Seq<usize>,
    pair: PairOfFilters,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
)
    requires
        columns.len() <= usize::MAX,
        has_columns(table.column_types(), columns),
        filter_columns.len() + 1 == key_rows.len() == key_columns.len(),
        pair.first < filter_columns.len(),
        pair.second < filter_columns.len(),
        forall|f: int|
            0 <= f < filter_columns.len() ==> {
                &&& (#[trigger] filter_columns[f]) < columns.len()
                &&& table.column_types()[columns[filter_columns[f] as int] as int] == Type::Int32
            },
    ensures
        ({
            let selection = selection_with_pairs(
                table,
                columns,
                filter_columns,
                pair,
                key_rows,
                key_columns,
            );
            let all = rows_with_columns(table.rows_by_row_group(), columns);
            selection.selected_of(all) == rows_with_keys_and_pairs(
                all,
                key_rows,
                key_columns,
                filter_columns,
                pair,
            )
        }),
{
    let selection = selection_with_pairs(
        table,
        columns,
        filter_columns,
        pair,
        key_rows,
        key_columns,
    );
    let groups = table.rows_by_row_group();
    let all = rows_with_columns(groups, columns);
    let passes = selection.passes();
    let of_filters = key_rows.drop_last();
    let columns_of_filters = key_columns.drop_last();
    let is_lost = has_no_key_or_pair(key_rows, key_columns, filter_columns, pair);
    let has_keys = |row: Row| !is_lost(row);
    rows_have_their_types(table);
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies row.len() == columns.len() && passes(
        row,
    ) == has_keys(row) by {
        scanned_rows_are_from_the_table(groups, columns, row);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < groups.len() && 0 <= i < groups[row_group].len() && row
                == pick_columns(#[trigger] groups[row_group][i], columns);
        let source = groups[row_group][i];
        assert(has_types(source, table.column_types()));
        assert forall|f: int| 0 <= f < of_filters.len() implies {
            &&& is_null_or::<i32>(row, filter_columns[f] as int)
            &&& is_allowed_key(selection.key_sets[f], row[filter_columns[f] as int])
                == is_equal_to_a_key(
                row[filter_columns[f] as int],
                #[trigger] of_filters[f],
                columns_of_filters[f] as int,
            )
        } by {
            let place = filter_columns[f];
            let column = columns[place as int] as int;
            let value = row[place as int];
            assert(value == source[column]);
            assert(is_null_or_value(source, column, table.column_types()[column]));
            assert(is_null_or::<i32>(source, column));
            if value == Value::Null {
                assert forall|other: Row| !are_equal(other[columns_of_filters[f] as int], value) by {}
            }
        }
        let first = row[filter_columns[pair.first as int] as int];
        let second = row[filter_columns[pair.second as int] as int];
        let combined = combined_value(first, second, pair.factor as int);
        if combined == Value::Null {
            assert forall|other: Row| !are_equal(other[key_columns.last() as int], combined) by {}
        }
        assert(selection.passes_pair(row) == is_equal_to_a_key(
            combined,
            key_rows.last(),
            key_columns.last() as int,
        ));
        let passes_filters = selection.passes_first(selection.key_sets.len() as int);
        if passes_filters(row) {
            assert forall|f: int| 0 <= f < of_filters.len() implies is_equal_to_a_key(
                row[filter_columns[f] as int],
                #[trigger] of_filters[f],
                columns_of_filters[f] as int,
            ) by {
                assert(is_allowed_key(selection.key_sets[f], row[filter_columns[f] as int]));
            }
        } else {
            let f = choose|f: int|
                0 <= f < selection.key_sets.len() && !is_allowed_key(
                    #[trigger] selection.key_sets[f],
                    row[filter_columns[f] as int],
                );
            assert(!is_equal_to_a_key(
                row[filter_columns[f] as int],
                of_filters[f],
                columns_of_filters[f] as int,
            ));
        }
    }
    let passing = all.filter(passes);
    assert(passing =~= all.filter(has_keys));
    assert forall|row: Row| #[trigger] passing.count(row) > 0 implies row.len() == columns.len() by {
        assert(all.count(row) > 0);
    }
    reading_all_columns_changes_nothing(passing, columns.len());
}

/// What one worker needs to start selecting rows once the keys are there.
struct SelectorParts {
    filter_columns: Vec<usize>,
    pair: PairOfFilters,
    column_types: Vec<Type>,
    /// Where the range of the keys of each filter is published, for `pruning` to read.
    ranges: Vec<KeyRange>,
    pruning: Option<RowGroupFilter>,
    /// The column of each filter in the table.
    filtered: Vec<usize>,
    share: RowGroupShare,
}

impl SelectorParts {
    spec fn are_for(self, selection: Selection, key_rows: Seq<Rows>, key_columns: Seq<usize>) -> bool {
        &&& selection.is_valid()
        &&& selection.can_prune_with(self.pruning)
        &&& self.share.is_for(selection)
        &&& self.ranges.len() == selection.key_sets.len()
        &&& forall|f: int|
            0 <= f < self.ranges.len() ==> (#[trigger] self.ranges[f]).is_of(selection.key_sets[f])
        &&& self.filtered.len() == selection.key_sets.len()
        &&& forall|f: int|
            0 <= f < self.filtered.len() ==> {
                &&& (#[trigger] self.filtered[f]) == selection.columns[selection.filter_columns[f] as int]
                &&& self.filtered[f] < selection.table.column_types().len()
                &&& selection.table.column_types()[self.filtered[f] as int] == Type::Int32
            }
        &&& self.filter_columns@ == selection.filter_columns
        &&& self.column_types@ == selection.column_types
        &&& selection.sent_columns == all_columns(self.column_types.len() as nat)
        &&& has_sets_of_keys(selection, self.pair, key_rows, key_columns)
        &&& self.filter_columns.len() + 1 == key_rows.len()
        &&& self.filter_columns.len() < usize::MAX
    }

    /// The operator of one worker: it takes the flags of the keys of each chain, publishes
    /// their ranges and their wide gaps, and asks for the row groups of the worker that can
    /// hold a key of each filter. If a range or a gap cannot be published, the operator fails
    /// when it gets rows to read.
    fn create_operator(
        self,
        tables: AllSent<KeyTables>,
        Ghost(selection): Ghost<Selection>,
        Ghost(key_rows): Ghost<Seq<Rows>>,
        Ghost(key_columns): Ghost<Seq<usize>>,
        Ghost(distinct): Ghost<Seq<bool>>,
    ) -> (operator: SelectRequestedRows)
        requires
            self.are_for(selection, key_rows, key_columns),
            are_all_tables_of(tables@, key_rows, key_columns, distinct),
        ensures
            operator.invariant(),
            operator.definition() == self.share.definition(selection),
            operator.history() == Seq::<Taken<ReadRange, RecordBatch>>::empty(),
    {
        let made = tables.as_slice();
        let filters = if made.len() == 1 {
            made[0].filters.clone()
        } else {
            // No chain has a row, so no filter has a key.
            let mut without_keys: Vec<AllowedKeys> = Vec::new();
            for f in 0..self.filter_columns.len() + 1
                invariant
                    without_keys.len() == f,
                    self.filter_columns.len() + 1 == key_rows.len() == key_columns.len(),
                    forall|g: int| 0 <= g < key_rows.len() ==> (#[trigger] key_rows[g]).len() == 0,
                    forall|g: int|
                        0 <= g < f ==> (#[trigger] without_keys[g]).are_keys(
                            keys_in_column(key_rows[g], key_columns[g] as int),
                        ),
            {
                let allowed = AllowedKeys::create(0, KeyFlags::create(0));
                proof {
                    let rows = key_rows[f as int];
                    assert(rows.len() == 0);
                    assert forall|key: i32| #[trigger]
                        allowed.has(key as int) == keys_in_column(rows, key_columns[f as int] as int)(
                        key as int,
                    ) by {
                        assert forall|other: Row| rows.count(other) == 0 by {}
                    }
                }
                without_keys.push(allowed);
            }
            Arc::new(without_keys)
        };
        proof {
            let last = selection.key_sets.len() as int;
            assert forall|f: int| 0 <= f < last implies (#[trigger] filters@[f]).are_keys(
                selection.key_sets[f],
            ) by {
                assert(key_rows.drop_last()[f] == key_rows[f]);
                assert(key_columns.drop_last()[f] == key_columns[f]);
            }
            assert(filters@[last].are_keys(selection.pair->Some_0.keys));
        }
        assert(are_filters_for(filters@, selection));
        let mut f: usize = 0;
        while f < self.ranges.len()
            invariant
                self.are_for(selection, key_rows, key_columns),
                are_filters_for(filters@, selection),
                f <= self.ranges.len(),
            decreases self.ranges.len() - f,
        {
            match self.ranges[f].publish(&filters[f], Ghost(selection.key_sets[f as int])) {
                Ok(_) => {},
                Err(_) => {
                    return SelectRequestedRows::create_failing(
                        "the range of the keys could not be published",
                        self.share,
                        Ghost(selection),
                    );
                },
            }
            f += 1;
        }
        let mut gaps: Vec<Vec<KeyGap>> = Vec::with_capacity(self.filtered.len());
        for f in 0..self.filtered.len()
            invariant
                self.are_for(selection, key_rows, key_columns),
                are_filters_for(filters@, selection),
                gaps.len() == f,
                forall|other: int, g: int|
                    0 <= other < f && 0 <= g < gaps[other].len() ==> (#[trigger] gaps[other][g]).is_of(
                        selection.key_sets[other],
                    ),
        {
            match publish_gaps(&filters[f], Ghost(selection.key_sets[f as int])) {
                Ok(of_filter) => {
                    gaps.push(of_filter);
                },
                Err(_) => {
                    return SelectRequestedRows::create_failing(
                        "the gaps between the keys could not be published",
                        self.share,
                        Ghost(selection),
                    );
                },
            }
        }
        let pruning = leave_out_row_groups_in_gaps(
            &self.share.table,
            &self.filtered,
            &gaps,
            self.pruning,
            Ghost(selection),
        );
        let mut sent_columns: Vec<usize> = Vec::with_capacity(self.column_types.len());
        for column in 0..self.column_types.len()
            invariant
                sent_columns.len() == column,
                forall|other: int| 0 <= other < column ==> #[trigger] sent_columns[other] == other,
        {
            sent_columns.push(column);
        }
        assert(sent_columns@ =~= selection.sent_columns);
        // Only row groups that the filter keeps are asked for, so the selector needs none.
        let selector = RowSelector::create(
            filters,
            self.filter_columns,
            Some(self.pair),
            sent_columns,
            self.column_types,
            None,
            Ghost(selection),
        );
        SelectRequestedRows::create(selector, pruning, self.share, Ghost(selection))
    }
}

/// The closure that creates the operator of one worker.
fn create_with_keys(
    parts: SelectorParts,
    Ghost(selection): Ghost<Selection>,
    Ghost(key_rows): Ghost<Seq<Rows>>,
    Ghost(key_columns): Ghost<Seq<usize>>,
    Ghost(distinct): Ghost<Seq<bool>>,
) -> (create: impl FnOnce(AllSent<KeyTables>) -> SelectRequestedRows)
    requires
        parts.are_for(selection, key_rows, key_columns),
    ensures
        forall|tables: AllSent<KeyTables>|
            are_all_tables_of(tables@, key_rows, key_columns, distinct) ==> #[trigger] creates_after(
                create,
                tables,
                parts.share.definition(selection),
            ),
{
    move |tables: AllSent<KeyTables>| -> (operator: SelectRequestedRows)
        requires
            are_all_tables_of(tables@, key_rows, key_columns, distinct),
        ensures
            operator.invariant(),
            operator.definition() == parts.share.definition(selection),
            operator.history() == Seq::<Taken<ReadRange, RecordBatch>>::empty(),
        {
            parts.create_operator(
                tables,
                Ghost(selection),
                Ghost(key_rows),
                Ghost(key_columns),
                Ghost(distinct),
            )
        }
}

/// The selective scan of `select_rows_with_keys` with one more test: the keys that a row holds
/// for two of the filters have to be allowed together. The last chain has the combined numbers
/// (`combine`) of the allowed pairs. The two keys were read for their filters, so the test
/// reads nothing, and the other columns are only read for the rows that pass it.
pub fn select_rows_with_keys_and_pairs(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    types: &Vec<Type>,
    key_chains: Vec<RecordBatchOperatorSpec>,
    key_columns: Vec<usize>,
    filter_columns: Vec<usize>,
    pair: PairOfFilters,
    Ghost(key_rows): Ghost<Seq<Rows>>,
    Ghost(key_types): Ghost<Seq<Seq<Type>>>,
) -> (chain: RecordBatchOperatorSpec)
    requires
        columns.len() > 0,
        has_readable_columns(table.column_types(), columns@),
        types@ == pick_columns(table.column_types(), columns@),
        1 < key_chains.len() == key_rows.len() == key_types.len(),
        key_columns.len() == key_chains.len(),
        filter_columns.len() + 1 == key_chains.len(),
        pair.first < filter_columns.len(),
        pair.second < filter_columns.len(),
        forall|f: int|
            0 <= f < key_chains.len() ==> {
                &&& (#[trigger] key_chains[f]).worker_count() == worker_count(*dispatcher)
                &&& sends_exactly(key_chains[f], key_rows[f], key_types[f])
                &&& key_columns[f] < key_types[f].len()
                &&& key_types[f][key_columns[f] as int] == Type::Int32
            },
        forall|f: int|
            0 <= f < filter_columns.len() ==> {
                &&& (#[trigger] filter_columns[f]) < columns.len()
                &&& types[filter_columns[f] as int] == Type::Int32
            },
    ensures
        chain.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            chain,
            rows_with_keys_and_pairs(
                project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                key_rows,
                key_columns@,
                filter_columns@,
                pair,
            ),
            types@,
        ),
{
    let mut distinct_keys: Vec<bool> = Vec::with_capacity(key_chains.len());
    for f in 0..key_chains.len()
        invariant
            distinct_keys.len() == f,
    {
        distinct_keys.push(false);
    }
    let ghost read = columns@;
    let ghost distinct = distinct_keys@;
    let ghost selection = selection_with_pairs(
        &**table,
        read,
        filter_columns@,
        pair,
        key_rows,
        key_columns@,
    );
    proof {
        assert forall|f: int| 0 <= f < key_columns.len() implies {
            &&& (#[trigger] key_columns[f]) < key_types[f].len()
            &&& key_types[f][key_columns[f] as int] == Type::Int32
        } by {
            assert(key_chains[f].worker_count() == worker_count(*dispatcher));
        }
        assert(selection.sent_types() =~= types@);
        assert(selection.is_valid());
    }
    let tables = list_keys_once(
        key_chains,
        copy_numbers(&key_columns),
        distinct_keys,
        Ghost(key_rows),
        Ghost(key_types),
    );
    // The column of each filter in the table.
    let mut filtered: Vec<usize> = Vec::with_capacity(filter_columns.len());
    for f in 0..filter_columns.len()
        invariant
            filtered.len() == f,
            selection.is_valid(),
            selection.filter_columns == filter_columns@,
            selection.columns == columns@,
            selection.column_types == types@,
            selection.table == **table,
            has_readable_columns(table.column_types(), columns@),
            types@ == pick_columns(table.column_types(), columns@),
            forall|g: int|
                0 <= g < f ==> {
                    &&& (#[trigger] filtered[g]) == columns[filter_columns[g] as int]
                    &&& filtered[g] < table.column_types().len()
                    &&& table.column_types()[filtered[g] as int] == Type::Int32
                },
    {
        assert(selection.filter_columns[f as int] < selection.columns.len());
        assert(types[filter_columns[f as int] as int] == Type::Int32);
        filtered.push(columns[filter_columns[f]]);
    }
    let worker_count = dispatcher.worker_count();
    let (ranges, senders, Ghost(requests)) = read_requested_ranges(
        dispatcher,
        table,
        copy_numbers(&columns),
    );
    let ghost all_senders = senders@;
    let ghost definitions = selecting_definitions(selection, requests);
    let mut create = Vec::new();
    for sender in iter: senders
        invariant
            iter.seq() == all_senders,
            all_senders.len() == worker_count == requests.len(),
            create.len() == iter.index(),
            definitions == selecting_definitions(selection, requests),
            selection == selection_with_pairs(
                &**table,
                read,
                filter_columns@,
                pair,
                key_rows,
                key_columns@,
            ),
            selection.is_valid(),
            read == columns@,
            columns.len() > 0,
            filter_columns.len() + 1 == key_rows.len() == key_columns.len(),
            filter_columns.len() < usize::MAX,
            has_readable_columns(table.column_types(), read),
            types@ == selection.column_types,
            filtered.len() == filter_columns.len() == selection.key_sets.len(),
            forall|g: int|
                0 <= g < filtered.len() ==> {
                    &&& (#[trigger] filtered[g]) == columns[filter_columns[g] as int]
                    &&& filtered[g] < table.column_types().len()
                    &&& table.column_types()[filtered[g] as int] == Type::Int32
                },
            forall|w: int|
                0 <= w < all_senders.len() ==> {
                    let sender = #[trigger] all_senders[w];
                    &&& sender.plan() == plan_late_requests(**table, read)
                    &&& sender.requests() == requests[w]
                    &&& sender.sent() == Seq::<Request>::empty()
                    &&& !sender.closed()
                },
            forall|all_tables: AllSent<KeyTables>, w: int|
                are_all_tables_of(all_tables@, key_rows, key_columns@, distinct) && 0 <= w
                    < create.len() ==> #[trigger] creates_after(
                    create[w],
                    all_tables,
                    definitions[w],
                ),
    {
        let worker = create.len();
        let mut ranges: Vec<KeyRange> = Vec::with_capacity(filtered.len());
        for f in 0..filtered.len()
            invariant
                ranges.len() == f,
                filtered.len() == selection.key_sets.len(),
                forall|g: int| 0 <= g < f ==> (#[trigger] ranges[g]).is_of(selection.key_sets[g]),
        {
            ranges.push(KeyRange::create(Ghost(selection.key_sets[f as int])));
        }
        let pruning = leave_out_row_groups_without_a_key(
            table,
            &filtered,
            &ranges,
            Ghost(selection),
        );
        let share = RowGroupShare {
            sender,
            table: table.clone(),
            columns: copy_numbers(&columns),
            worker,
            worker_count,
        };
        let parts = SelectorParts {
            filter_columns: copy_numbers(&filter_columns),
            pair,
            column_types: copy_types(types),
            ranges,
            pruning,
            filtered: copy_numbers(&filtered),
            share,
        };
        proof {
            assert(share.definition(selection) == definitions[worker as int]);
        }
        let ghost earlier = create@;
        let create_operator = create_with_keys(
            parts,
            Ghost(selection),
            Ghost(key_rows),
            Ghost(key_columns@),
            Ghost(distinct),
        );
        proof {
            assert forall|all_tables: AllSent<KeyTables>|
                are_all_tables_of(all_tables@, key_rows, key_columns@, distinct) implies creates_after(
                create_operator,
                all_tables,
                definitions[worker as int],
            ) by {
                assert(parts.are_for(selection, key_rows, key_columns@));
                assert(creates_after(create_operator, all_tables, parts.share.definition(selection)));
                assert(parts.share.definition(selection) == definitions[worker as int]);
            }
        }
        create.push(create_operator);
        proof {
            assert forall|w: int| 0 <= w < earlier.len() implies create[w] == earlier[w] by {}
        }
    }
    let rows = select_requested_rows_after(
        dispatcher,
        table,
        ranges,
        tables,
        create,
        Ghost(selection),
        Ghost(requests),
    );
    let chain = RecordBatchOperatorSpec::from_spec(rows);
    proof {
        let groups = table.rows_by_row_group();
        let all = project(table_rows(groups), read_columns(read));
        a_scan_is_a_projection(groups, read);
        rows_with_pairs_are_selected(
            &**table,
            read,
            filter_columns@,
            pair,
            key_rows,
            key_columns@,
        );
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(sent, true) implies rows_of_workers(sent) == selection.selected_of(all) by {
            assert(rows.can_send(sent, true));
            rows_of_workers_are_rows_of_batches(sent);
        }
    }
    chain
}

} // verus!
