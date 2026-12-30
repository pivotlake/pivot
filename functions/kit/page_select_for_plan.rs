//! The selective scan as a step of a plan that is written with the kit: in place of the scan of
//! a large table that the plan joins with small chains, a scan that only sends the rows whose
//! keys those chains have.
//!
//! `select_rows_with_keys` takes the columns to read, as `kit_scan::scan_rows` does, and for
//! each filter a chain with the keys and the column that has to hold one of them. The chains
//! are run to their end before the table is read. One worker then makes the flags of all keys,
//! and every worker of the scan reads those.
//!
//! `select_rows_with_distinct_keys` is the same scan for a plan that needs to know that a chain
//! has each key once: for each chain of which `distinct_keys` says so, the query fails if two
//! of its rows have the same key, and a scan that has finished promises `has_each_key_once`.
//!
//! The join after the scan needs the rows of such a chain too. So that they are read once:
//! - share the chain: `kit_share::share_rows(chain, 2)` returns two readers of it,
//! - give one reader to the scan as the chain with the keys, and the other one to the join,
//! - put `kit_share::run_with_source` around the end of the whole plan, once for each chain
//!   that is shared. The scan and the join both have to be a part of what it is given.
//!
//! The scan sends all columns that it reads, also those of the filters. What it promises is
//! said against the plan's scan of the same columns: only rows are missing in which a filter
//! column is equal to the key of no row of its chain (`sends_all_but`, with
//! `has_key_of_no_row`). A join after it that has `filter column = key column` among its
//! conditions loses nothing by that: `kit_lost_rows` has the lemmas, one for each step of the
//! plan, and `equal_values_have_a_key` shows what they ask for. A plan that does not need a
//! filter column after the scan leaves it out at the join.
//!
//! The order of the filters is the order in which they are looked at. The first one is looked
//! at for every row of the row groups that are read, each later one only for the rows that
//! passed those before it: so the first filter should be the one that the fewest rows pass.
//!
//! Every filter also leaves out whole row groups, whichever place it has: a row group whose
//! smallest and largest value in the filter's column are outside the range of its keys is not
//! read at all, and neither is one whose values all lie in one gap between two neighbouring
//! keys. A filter of the column that the table is stored by does that well, and does not have
//! to come first for it: with keys like one month of every year, most row groups lie in a gap,
//! and the filter that the fewest rows pass can come first. Only wide gaps count: at least one
//! part in 512 of the distance from the smallest to the largest key (`page_prune_row_groups`).
//!
//! What a column costs depends on its place and on how the file stores it. A page is what one
//! column has for one row group.
//! - The first filter: a page with a dictionary costs a look at each run of its positions, and
//!   a page that stores the differences between its values a look at every value.
//! - A later filter or a column that is only sent: a page without a row that is left is not
//!   opened. In a page with one, everything before the last such row is still passed, because
//!   runs have no index: one step for each run of levels and for each run of positions,
//!   however few rows are read. A column whose values repeat over neighbouring rows has many
//!   short runs and costs the most to pass; NULLs that are spread over the rows make as many
//!   runs of levels.
//! - In a page that stores differences, a value is the sum of all differences before it, so all
//!   of them up to the last row that is read are added up. Values are only written out for the
//!   parts of the page that have such a row. The file stores a column so that has too many
//!   distinct values for a dictionary.
//! - This holds for columns of 32-bit integers and of decimals of at most 18 digits that the
//!   file stores as 32-bit integers. Any other column is read by the reader of the spec
//!   library, which first marks every row of the page that has a value.
//! - Where one row in four or more of a range is read, the reader of the spec library reads
//!   these columns too: it decodes the page whole, which costs less for a row than reading at
//!   single rows. That is the case after a first filter that most rows of a row group pass,
//!   like the days where the table is stored by the day.

use super::kit_distinct_keys::has_each_key_once;
use super::kit_lost_rows::{has_all_but, sends_all_but};
use super::kit_rows::sends_exactly;
use super::page_key_chains::{
    are_equal, ends_after, has_run_to_its_end, is_equal_to_a_key, keys_in_column,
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
    AllowedKeys, KeyFlags, KeySet, RowSelector, Selection, are_filters_of, is_allowed_key,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::{ParquetTable, RowGroupFilter};
use planner::types::Type;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::arrivals::{rows_in, rows_of_workers_are_rows_of_batches};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::chain_after::{AllSent, creates_after};
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or};
use sql_semantics::pipeline::operator::{Taken, UnarySpec};
use sql_semantics::query::{rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::{
    Table, has_readable_columns, has_types, rows_have_their_types,
};
use sql_semantics::scan::request_injector::RequestSender;
use sql_semantics::scan::table_reads::Request;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether a row of the scan is missing: one of its filter columns is equal to the key of no
/// row of the chain of that filter. Filter `f` is on column `filter_columns[f]` of the row, and
/// its keys are in column `key_columns[f]` of `key_rows[f]`.
pub open spec fn has_key_of_no_row(
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
    filter_columns: Seq<usize>,
) -> spec_fn(Row) -> bool {
    |row: Row|
        exists|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                row[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            )
}

/// The numbers that each filter allows.
pub open spec fn key_sets_of(key_rows: Seq<Rows>, key_columns: Seq<usize>) -> Seq<KeySet> {
    Seq::new(key_rows.len(), |f: int| keys_in_column(key_rows[f], key_columns[f] as int))
}

/// All of `count` columns, in their order.
pub open spec fn all_columns(count: nat) -> Seq<usize> {
    Seq::new(count, |column: int| column as usize)
}

/// What the scan does: it reads `columns` of `table`, keeps the rows with a key of every
/// chain, and sends all the columns.
pub open spec fn selection_with_keys(
    table: &ParquetTable,
    columns: Seq<usize>,
    filter_columns: Seq<usize>,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
) -> Selection {
    Selection {
        table: *table,
        columns,
        column_types: pick_columns(table.column_types(), columns),
        filter_columns,
        key_sets: key_sets_of(key_rows, key_columns),
        sent_columns: all_columns(columns.len()),
        pair: None,
    }
}

/// The rows of a scan that have a key of every chain.
pub open spec fn rows_with_keys(
    all: Rows,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
    filter_columns: Seq<usize>,
) -> Rows {
    all.filter(|row: Row| !has_key_of_no_row(key_rows, key_columns, filter_columns)(row))
}

/// A value that is equal to what a row of a chain has in its key column has a key.
pub proof fn equal_values_have_a_key(rows: Rows, column: int, row: Row, value: Value)
    requires
        rows.count(row) > 0,
        are_equal(row[column], value),
    ensures
        is_equal_to_a_key(value, rows, column),
{
}

/// Rows with `count` columns stay as they are if all the columns are read.
pub proof fn reading_all_columns_changes_nothing(rows: Rows, count: nat)
    requires
        count <= usize::MAX,
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == count,
    ensures
        project(rows, read_columns(all_columns(count))) == rows,
    decreases rows.len(),
{
    let expressions = read_columns(all_columns(count));
    if rows.len() == 0 {
        assert(rows =~= Multiset::empty());
        assert(project(Multiset::<Row>::empty(), expressions) == Multiset::<Row>::empty());
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows =~= others.insert(row));
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies other.len() == count by {
            assert(rows.count(other) > 0);
        }
        reading_all_columns_changes_nothing(others, count);
        project_adds_a_row(others, expressions, row);
        assert(evaluate_each(expressions, row) =~= row);
    }
}

/// What the scan sends, against the scan of the same columns that the plan has: the rows that
/// have a key of every chain, so all rows but those.
proof fn rows_with_keys_are_selected(
    table: &ParquetTable,
    columns: Seq<usize>,
    filter_columns: Seq<usize>,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
)
    requires
        columns.len() <= usize::MAX,
        has_columns(table.column_types(), columns),
        filter_columns.len() == key_rows.len() == key_columns.len(),
        forall|f: int|
            0 <= f < filter_columns.len() ==> {
                &&& (#[trigger] filter_columns[f]) < columns.len()
                &&& table.column_types()[columns[filter_columns[f] as int] as int] == Type::Int32
            },
    ensures
        ({
            let selection = selection_with_keys(table, columns, filter_columns, key_rows, key_columns);
            let all = rows_with_columns(table.rows_by_row_group(), columns);
            let selected = selection.selected_of(all);
            &&& selected == rows_with_keys(all, key_rows, key_columns, filter_columns)
            &&& has_all_but(selected, all, has_key_of_no_row(key_rows, key_columns, filter_columns))
        }),
{
    let selection = selection_with_keys(table, columns, filter_columns, key_rows, key_columns);
    let groups = table.rows_by_row_group();
    let all = rows_with_columns(groups, columns);
    let passes = selection.passes();
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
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
        assert forall|f: int| 0 <= f < key_rows.len() implies is_allowed_key(
            selection.key_sets[f],
            row[filter_columns[f] as int],
        ) == is_equal_to_a_key(
            row[filter_columns[f] as int],
            #[trigger] key_rows[f],
            key_columns[f] as int,
        ) by {
            let place = filter_columns[f];
            let column = columns[place as int] as int;
            let value = row[place as int];
            assert(value == source[column]);
            assert(is_null_or_value(source, column, table.column_types()[column]));
            assert(is_null_or::<i32>(source, column));
            if value == Value::Null {
                assert forall|other: Row| !are_equal(other[key_columns[f] as int], value) by {}
            }
        }
        if passes(row) {
            assert forall|f: int| 0 <= f < key_rows.len() implies is_equal_to_a_key(
                row[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            ) by {
                assert(is_allowed_key(selection.key_sets[f], row[filter_columns[f] as int]));
            }
        }
    }
    let passing = all.filter(passes);
    assert(passing =~= all.filter(has_keys));
    assert forall|row: Row| #[trigger] passing.count(row) > 0 implies row.len() == columns.len() by {
        assert(all.count(row) > 0);
    }
    reading_all_columns_changes_nothing(passing, columns.len());
    assert forall|row: Row| all.count(row) > passing.count(row) implies is_lost(row) by {
        assert(!passes(row));
        assert(!has_keys(row));
    }
}

/// A copy of a list of numbers, for the closure of each worker to keep.
pub fn copy_numbers(numbers: &Vec<usize>) -> (copy: Vec<usize>)
    ensures
        copy@ == numbers@,
{
    let mut copy: Vec<usize> = Vec::with_capacity(numbers.len());
    for i in 0..numbers.len()
        invariant
            copy.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] copy[j] == numbers[j],
    {
        copy.push(numbers[i]);
    }
    assert(copy@ =~= numbers@);
    copy
}

/// A copy of a list of types, for the closure of each worker to keep.
pub fn copy_types(types: &Vec<Type>) -> (copy: Vec<Type>)
    ensures
        copy@ == types@,
{
    let mut copy: Vec<Type> = Vec::with_capacity(types.len());
    for i in 0..types.len()
        invariant
            copy.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] copy[j] == types[j],
    {
        copy.push(types[i].clone());
    }
    assert(copy@ =~= types@);
    copy
}

/// What one worker needs to start selecting rows once the keys are there.
struct SelectorParts {
    filter_columns: Vec<usize>,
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
        &&& selection.pair is None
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
        &&& selection.key_sets == key_sets_of(key_rows, key_columns)
        &&& self.filter_columns.len() == key_rows.len()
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
            for f in 0..self.filter_columns.len()
                invariant
                    without_keys.len() == f,
                    self.filter_columns.len() == key_rows.len() == selection.key_sets.len(),
                    selection.key_sets == key_sets_of(key_rows, key_columns),
                    forall|g: int| 0 <= g < key_rows.len() ==> (#[trigger] key_rows[g]).len() == 0,
                    forall|g: int|
                        0 <= g < f ==> (#[trigger] without_keys[g]).are_keys(selection.key_sets[g]),
            {
                let allowed = AllowedKeys::create(0, KeyFlags::create(0));
                proof {
                    let rows = key_rows[f as int];
                    assert(rows.len() == 0);
                    assert forall|key: i32| #[trigger]
                        allowed.has(key as int) == selection.key_sets[f as int](key as int) by {
                        assert forall|other: Row| rows.count(other) == 0 by {}
                    }
                }
                without_keys.push(allowed);
            }
            Arc::new(without_keys)
        };
        assert(are_filters_of(filters@, selection.key_sets));
        let mut f: usize = 0;
        while f < self.ranges.len()
            invariant
                self.are_for(selection, key_rows, key_columns),
                are_filters_of(filters@, selection.key_sets),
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
                are_filters_of(filters@, selection.key_sets),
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
            None,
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

/// In place of `scan_rows(dispatcher, table, columns)` where the plan joins the rows with
/// small chains: the rows that have a key of every chain. Chain `f` sends `key_rows[f]`, with
/// its keys in column `key_columns[f]`; a row is sent if, for every `f`, its column
/// `filter_columns[f]` (a place in `columns`) is equal to the key of one of them. The chains run
/// to their end before the table is read, so the returned chain can only be finished if each of
/// them can be: what a step of such a chain makes sure of before it finishes is true whenever
/// the returned chain has finished.
pub fn select_rows_with_keys(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    types: &Vec<Type>,
    key_chains: Vec<RecordBatchOperatorSpec>,
    key_columns: Vec<usize>,
    filter_columns: Vec<usize>,
    Ghost(key_rows): Ghost<Seq<Rows>>,
    Ghost(key_types): Ghost<Seq<Seq<Type>>>,
) -> (chain: RecordBatchOperatorSpec)
    requires
        columns.len() > 0,
        has_readable_columns(table.column_types(), columns@),
        types@ == pick_columns(table.column_types(), columns@),
        0 < key_chains.len() == key_rows.len() == key_types.len(),
        key_columns.len() == key_chains.len(),
        filter_columns.len() == key_chains.len(),
        forall|f: int|
            0 <= f < key_chains.len() ==> {
                &&& (#[trigger] key_chains[f]).worker_count() == worker_count(*dispatcher)
                &&& sends_exactly(key_chains[f], key_rows[f], key_types[f])
                &&& key_columns[f] < key_types[f].len()
                &&& key_types[f][key_columns[f] as int] == Type::Int32
                &&& filter_columns[f] < columns.len()
                &&& types[filter_columns[f] as int] == Type::Int32
            },
    ensures
        chain.worker_count() == worker_count(*dispatcher),
        !chain.is_in_order(),
        sends_all_but(
            chain,
            project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
            has_key_of_no_row(key_rows, key_columns@, filter_columns@),
            types@,
        ),
        sends_exactly(
            chain,
            rows_with_keys(
                project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                key_rows,
                key_columns@,
                filter_columns@,
            ),
            types@,
        ),
        forall|f: int| 0 <= f < key_chains.len() ==> ends_after(chain, #[trigger] key_chains[f]),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            chain.can_send(sent, is_finished) ==> rows_of_items(
                sent.flatten_alt(),
                rows_in(),
            ).subset_of(project(table_rows(table.rows_by_row_group()), read_columns(columns@))),
{
    let mut distinct_keys: Vec<bool> = Vec::with_capacity(key_chains.len());
    for f in 0..key_chains.len()
        invariant
            distinct_keys.len() == f,
    {
        distinct_keys.push(false);
    }
    select_rows_with_distinct_keys(
        dispatcher,
        table,
        columns,
        types,
        key_chains,
        key_columns,
        filter_columns,
        distinct_keys,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The same scan as `select_rows_with_keys`, which also makes sure that chains have each key
/// once: for each `f` with `distinct_keys[f]`, the query fails if two rows of chain `f` have
/// the same key. Whenever the returned chain has finished, such a chain has each key once.
pub fn select_rows_with_distinct_keys(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    types: &Vec<Type>,
    key_chains: Vec<RecordBatchOperatorSpec>,
    key_columns: Vec<usize>,
    filter_columns: Vec<usize>,
    distinct_keys: Vec<bool>,
    Ghost(key_rows): Ghost<Seq<Rows>>,
    Ghost(key_types): Ghost<Seq<Seq<Type>>>,
) -> (chain: RecordBatchOperatorSpec)
    requires
        columns.len() > 0,
        has_readable_columns(table.column_types(), columns@),
        types@ == pick_columns(table.column_types(), columns@),
        0 < key_chains.len() == key_rows.len() == key_types.len(),
        key_columns.len() == key_chains.len(),
        filter_columns.len() == key_chains.len(),
        distinct_keys.len() == key_chains.len(),
        forall|f: int|
            0 <= f < key_chains.len() ==> {
                &&& (#[trigger] key_chains[f]).worker_count() == worker_count(*dispatcher)
                &&& sends_exactly(key_chains[f], key_rows[f], key_types[f])
                &&& key_columns[f] < key_types[f].len()
                &&& key_types[f][key_columns[f] as int] == Type::Int32
                &&& filter_columns[f] < columns.len()
                &&& types[filter_columns[f] as int] == Type::Int32
            },
    ensures
        chain.worker_count() == worker_count(*dispatcher),
        !chain.is_in_order(),
        sends_all_but(
            chain,
            project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
            has_key_of_no_row(key_rows, key_columns@, filter_columns@),
            types@,
        ),
        sends_exactly(
            chain,
            rows_with_keys(
                project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                key_rows,
                key_columns@,
                filter_columns@,
            ),
            types@,
        ),
        forall|f: int| 0 <= f < key_chains.len() ==> ends_after(chain, #[trigger] key_chains[f]),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            chain.can_send(sent, is_finished) ==> rows_of_items(
                sent.flatten_alt(),
                rows_in(),
            ).subset_of(project(table_rows(table.rows_by_row_group()), read_columns(columns@))),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(sent, true) ==> forall|f: int|
                0 <= f < key_chains.len() && distinct_keys[f] ==> has_each_key_once(
                    #[trigger] key_rows[f],
                    key_columns[f] as int,
                ),
{
    let ghost read = columns@;
    let ghost distinct = distinct_keys@;
    let ghost all_key_chains = key_chains@;
    let ghost selection = selection_with_keys(
        &**table,
        read,
        filter_columns@,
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
        assert forall|f: int| 0 <= f < filter_columns.len() implies {
            &&& (#[trigger] filter_columns[f]) < columns.len()
            &&& types[filter_columns[f] as int] == Type::Int32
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
            selection == selection_with_keys(
                &**table,
                read,
                filter_columns@,
                key_rows,
                key_columns@,
            ),
            selection.is_valid(),
            read == columns@,
            columns.len() > 0,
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
        rows_with_keys_are_selected(&**table, read, filter_columns@, key_rows, key_columns@);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(sent, true) implies rows_of_workers(sent) == selection.selected_of(all) by {
            assert(rows.can_send(sent, true));
            rows_of_workers_are_rows_of_batches(sent);
        }
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            chain.can_send(sent, is_finished) implies rows_of_items(
            sent.flatten_alt(),
            rows_in(),
        ).subset_of(all) by {
            assert(rows.can_send(sent, is_finished));
            assert(selection.selected_of(all).subset_of(all));
        }
        assert forall|f: int| 0 <= f < all_key_chains.len() implies ends_after(
            chain,
            #[trigger] all_key_chains[f],
        ) by {
            assert(ends_after(tables, all_key_chains[f]));
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                chain.can_send(sent, true) implies has_run_to_its_end(all_key_chains[f]) by {
                assert(rows.can_send(sent, true));
                let taken = choose|taken: Seq<Seq<KeyTables>>| #[trigger] tables.can_send(taken, true);
            }
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(sent, true) implies have_keys_once(key_rows, key_columns@, distinct) by {
            assert(rows.can_send(sent, true));
            let taken = choose|taken: Seq<Seq<KeyTables>>| #[trigger] tables.can_send(taken, true);
        }
    }
    chain
}

} // verus!
