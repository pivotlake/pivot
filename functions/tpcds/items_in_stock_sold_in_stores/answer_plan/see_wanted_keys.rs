//! The operator that looks for wanted keys in one column of a table, and stops asking for more
//! of the table once it has seen every wanted key.
//!
//! Row group `g` belongs to worker `g % worker_count`. The operator of a worker is created once
//! the wanted keys are there. It asks for some of its row groups, spread over the whole table,
//! and when their rows have arrived and a wanted key is still missing, for twice as many more,
//! until it has asked for all of them (`ShareRounds`). It marks each wanted key that a range
//! holds, and when no range comes any more it sends the keys it has marked, each once.
//!
//! What it promises (`sees_wanted_keys`): every key it sends is wanted and is in a range it
//! took, and either it sends every wanted key, or it asked for every row group of its worker
//! and sends every wanted key that is in a range it took. It fails if the scan ends otherwise.

use super::page_column_rows::{find_rows_of_range, read_column_rows};
use super::page_key_chains::keys_in_column;
use super::page_key_rows::{KeptKeys, find_rows_with_allowed_keys};
use super::page_key_tables::{KeyTables, are_all_tables_of};
use super::page_ranges::{
    a_row_has_the_values_of_its_position, find_positions, has_positions_from, is_range_of,
};
use super::page_requested_ranges::{
    ReadRange, is_read_for_share, plan_late_requests, rows_of_read_range,
};
use super::page_select_rows::{AllowedKeys, KeyFlags, KeySet, has_bit, is_allowed_key};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{OperatorIO, Projection, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use parquet_engine::{DecodeRange, ParquetTable, QueryRowGroupMetadata, RowSelection};
use planner::types::Type;
use sql_semantics::examples::carry_info::WithInfo;
use sql_semantics::examples::read_pages::column_readers::{DecoderMemory, KeptColumn};
use sql_semantics::examples::read_pages::has_rows_of_types;
use sql_semantics::examples::read_pages::ranges::types_of;
use sql_semantics::examples::read_pages::row_groups::request_row_group;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::{are_passing_positions, rows_of_items, rows_of_one_item};
use sql_semantics::facts::whole_columns::projection_reads_whole_columns;
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column::Column;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::scan::parquet_table::{
    Table, can_be_projected, has_readable_columns, projected_columns,
};
use sql_semantics::scan::request_injector::RequestSender;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::{range_is_from_table, type_in_range, value_in_table};
use sql_semantics::scan::table_reads::{ReadRequest, Request, RequestedRow, is_from_table};
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The most words of flags that the wanted keys can have.
pub const MOST_WORDS_OF_WANTED_KEYS: usize = 0x100_0000;

/// The most row groups of a worker that its first round asks for, and half of that at least
/// when the worker has so many.
pub const MOST_ROW_GROUPS_AT_FIRST: usize = 8;

/// The row that has `key` in its only column.
pub open spec fn row_of_key(key: int) -> Row {
    seq![Value::Integer(key)]
}

/// Whether `row` has one column, with one of `keys`.
pub open spec fn is_wanted_row(keys: KeySet, row: Row) -> bool {
    row.len() == 1 && is_allowed_key(keys, row[0])
}

/// Which keys are looked for, and where: in the one column `columns` of `table`.
pub ghost struct KeySearch {
    pub table: ParquetTable,
    pub columns: Seq<usize>,
    pub keys: KeySet,
}

impl KeySearch {
    pub open spec fn is_valid(self) -> bool {
        &&& self.columns.len() == 1
        &&& has_readable_columns(self.table.column_types(), self.columns)
    }
}

/// The search for `keys` in the one column `columns` of `table`.
pub open spec fn search_for(table: &ParquetTable, columns: Seq<usize>, keys: KeySet) -> KeySearch {
    KeySearch { table: *table, columns, keys }
}

/// Whether `requests` ask for every row group of `worker` that has rows.
pub open spec fn asks_for_whole_share(
    search: KeySearch,
    worker_count: int,
    worker: int,
    requests: Seq<Request>,
) -> bool {
    forall|row_group: int|
        0 <= row_group < search.table.rows_by_row_group().len() && row_group % worker_count
            == worker ==> {
            ||| requests.contains(
                #[trigger] request_row_group(search.table, row_group, search.columns),
            )
            ||| search.table.rows_by_row_group()[row_group].len() == 0
        }
}

/// Takes ranges of the column, each read by the worker that its row group belongs to, and sends
/// wanted keys that the ranges hold. When it is finished it has sent every wanted key, or its
/// worker asked for all its row groups and it has sent every wanted key that a range holds:
/// `requests` is all that the worker reads.
pub open spec fn sees_wanted_keys(
    search: KeySearch,
    worker_count: int,
    worker: int,
    requests: Seq<Request>,
) -> OperatorDefinition<ReadRange, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<ReadRange>, range: ReadRange|
            {
                &&& is_range_of(range.item, search.table, search.columns)
                &&& has_rows_of_types(range.item, seq![Type::Int32])
            },
        allows: |history: Seq<Taken<ReadRange, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                let taken = items_taken(history);
                let sent_rows = rows_of_items(sent, rows_in());
                let taken_rows = rows_of_items(taken, rows_of_read_range());
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == seq![Type::Int32]
                &&& forall|i: int|
                    0 <= i < taken.len() ==> is_read_for_share(#[trigger] taken[i], worker_count)
                &&& forall|row: Row| #[trigger]
                    sent_rows.count(row) > 0 ==> is_wanted_row(search.keys, row) && taken_rows.count(
                        row,
                    ) > 0
                &&& is_finished ==> {
                    ||| forall|row: Row| #[trigger]
                        is_wanted_row(search.keys, row) ==> sent_rows.count(row) > 0
                    ||| {
                        &&& asks_for_whole_share(search, worker_count, worker, requests)
                        &&& forall|row: Row|
                            is_wanted_row(search.keys, row) && #[trigger] taken_rows.count(row) > 0
                                ==> sent_rows.count(row) > 0
                    }
                }
            },
    }
}

/// The row groups of one worker, and what the worker asks for them with.
pub struct WorkerShare {
    pub sender: RequestSender,
    pub table: Arc<ParquetTable>,
    /// The one column that is read.
    pub columns: Vec<usize>,
    pub worker: usize,
    pub worker_count: usize,
}

impl WorkerShare {
    /// Whether nothing was asked for yet, and the column is that of `search`.
    pub open spec fn is_for(self, search: KeySearch) -> bool {
        &&& search.is_valid()
        &&& self.worker < self.worker_count
        &&& *self.table == search.table
        &&& self.columns@ == search.columns
        &&& self.sender.plan() == plan_late_requests(*self.table, self.columns@)
        &&& self.sender.sent() == Seq::<Request>::empty()
        &&& !self.sender.closed()
    }

    /// What the operator of the worker has to do.
    pub open spec fn definition(self, search: KeySearch) -> OperatorDefinition<
        ReadRange,
        RecordBatch,
    > {
        sees_wanted_keys(
            search,
            self.worker_count as int,
            self.worker as int,
            self.sender.requests(),
        )
    }
}

/// The row groups of one worker, asked for in rounds. Each round asks for every `stride`th of
/// the worker's row groups that was not asked for yet, and the next one has half the stride, so
/// the row groups of each round are spread over the whole table. The round with stride one asks
/// for all that is left.
struct ShareRounds {
    sender: RequestSender,
    table: Arc<ParquetTable>,
    projection: Arc<Projection>,
    worker: usize,
    worker_count: usize,
    /// For each row group of the table, whether this worker asked for it or found it empty.
    requested: Vec<bool>,
    stride: usize,
    /// How many rows were asked for and have not arrived yet.
    pending_rows: u64,
    /// Whether every row group of the worker was asked for.
    has_whole_share: bool,
}

impl ShareRounds {
    /// Whether the rounds are of the row groups that `search` reads, where `requests` is all
    /// that the worker reads.
    spec fn is_valid(&self, search: KeySearch, requests: Seq<Request>) -> bool {
        let row_groups = search.table.rows_by_row_group();
        &&& search.is_valid()
        &&& *self.table == search.table
        &&& self.worker < self.worker_count
        &&& self.requested.len() == row_groups.len()
        &&& projected_columns(*self.projection) == read_columns(search.columns)
        &&& can_be_projected(search.table, *self.projection)
        &&& self.sender.plan() == plan_late_requests(search.table, search.columns)
        &&& self.sender.requests() == requests
        &&& forall|i: int|
            0 <= i < self.sender.sent().len() ==> {
                let row_group = (#[trigger] self.sender.sent()[i]).row_group;
                0 <= row_group < self.requested.len() && self.requested[row_group]
            }
        &&& forall|row_group: int|
            0 <= row_group < self.requested.len() && #[trigger] self.requested[row_group]
                && row_group % (self.worker_count as int) == self.worker ==> {
                ||| requests.contains(request_row_group(search.table, row_group, search.columns))
                ||| row_groups[row_group].len() == 0
            }
        &&& self.has_whole_share ==> forall|row_group: int|
            0 <= row_group < self.requested.len() && row_group % (self.worker_count as int)
                == self.worker ==> #[trigger] self.requested[row_group]
    }

    /// Once every row group of the worker was asked for, the requests are for its whole share.
    proof fn whole_share_is_asked_for(&self, search: KeySearch, requests: Seq<Request>)
        requires
            self.is_valid(search, requests),
            self.has_whole_share,
        ensures
            asks_for_whole_share(search, self.worker_count as int, self.worker as int, requests),
    {
        assert forall|row_group: int|
            0 <= row_group < search.table.rows_by_row_group().len() && row_group % (
            self.worker_count as int) == self.worker as int implies {
            ||| requests.contains(
                #[trigger] request_row_group(search.table, row_group, search.columns),
            )
            ||| search.table.rows_by_row_group()[row_group].len() == 0
        } by {
            assert(self.requested[row_group]);
        }
    }

    /// The rounds of `share`, of which none has asked for anything yet.
    fn create(share: WorkerShare, Ghost(search): Ghost<KeySearch>) -> (rounds: Self)
        requires
            share.is_for(search),
        ensures
            rounds.is_valid(search, share.sender.requests()),
            rounds.worker == share.worker,
            rounds.worker_count == share.worker_count,
            !rounds.sender.closed(),
    {
        let WorkerShare { sender, table, columns, worker, worker_count } = share;
        let projection = Arc::new(Projection { column_indices: columns, extracts: Vec::new() });
        proof {
            projection_reads_whole_columns(&*projection);
        }
        let row_group_count = table.row_groups().len();
        let mut requested: Vec<bool> = Vec::with_capacity(row_group_count);
        for row_group in 0..row_group_count
            invariant
                requested.len() == row_group,
                forall|earlier: int| 0 <= earlier < row_group ==> !#[trigger] requested[earlier],
        {
            requested.push(false);
        }
        // The largest stride with which the first round still asks for half of the most row
        // groups that it may ask for.
        let share_size = row_group_count / worker_count;
        let mut stride: usize = 1;
        while stride <= share_size / MOST_ROW_GROUPS_AT_FIRST
            invariant
                stride >= 1,
            decreases share_size - stride,
        {
            stride = stride * 2;
        }
        ShareRounds {
            sender,
            table,
            projection,
            worker,
            worker_count,
            requested,
            stride,
            pending_rows: 0,
            has_whole_share: false,
        }
    }

    /// Asks for the row groups of the next round, and for no more if that was the last one.
    fn request_round(&mut self, Ghost(search): Ghost<KeySearch>, Ghost(requests): Ghost<Seq<Request>>)
        requires
            old(self).is_valid(search, requests),
            !old(self).sender.closed(),
        ensures
            final(self).is_valid(search, requests),
            final(self).worker == old(self).worker,
            final(self).worker_count == old(self).worker_count,
            final(self).sender.closed() || final(self).stride < old(self).stride,
    {
        let ghost worker = self.worker;
        let ghost worker_count = self.worker_count;
        let stride = if self.stride == 0 {
            1
        } else {
            self.stride
        };
        let row_group_count = self.requested.len();
        // Whether the rows of every row group that was asked for could be counted.
        let mut is_counted = true;
        for row_group in 0..row_group_count
            invariant
                self.is_valid(search, requests),
                !self.sender.closed(),
                row_group_count == self.requested.len(),
                self.worker == worker,
                self.worker_count == worker_count,
                stride > 0,
                stride == 1 && is_counted ==> forall|earlier: int|
                    0 <= earlier < row_group && earlier % (worker_count as int) == worker
                        ==> #[trigger] self.requested[earlier],
        {
            if row_group % self.worker_count == self.worker && (row_group / self.worker_count)
                % stride == 0 && !self.requested[row_group] {
                let request = QueryRowGroupMetadata::new(
                    &self.table,
                    row_group,
                    RowSelection::All,
                    self.projection.clone(),
                );
                proof {
                    assert(request.request().positions =~= request_row_group(
                        search.table,
                        row_group as int,
                        search.columns,
                    ).positions);
                    assert(request.request() == request_row_group(
                        search.table,
                        row_group as int,
                        search.columns,
                    ));
                }
                let row_count = request.num_rows();
                if row_count <= 0 {
                    self.requested.set(row_group, true);
                } else if row_count as u64 > u64::MAX - self.pending_rows {
                    is_counted = false;
                } else {
                    self.sender.send(request);
                    self.pending_rows = self.pending_rows + row_count as u64;
                    self.requested.set(row_group, true);
                }
            }
        }
        if !is_counted {
            self.sender.close();
        } else if stride == 1 {
            self.has_whole_share = true;
            self.sender.close();
        } else {
            self.stride = stride / 2;
        }
    }

    /// Asks for rounds until rows of one are awaited. A round whose row groups are all empty
    /// asks for nothing, and no range would arrive to ask for the next one after.
    fn request_rows(&mut self, Ghost(search): Ghost<KeySearch>, Ghost(requests): Ghost<Seq<Request>>)
        requires
            old(self).is_valid(search, requests),
        ensures
            final(self).is_valid(search, requests),
            final(self).worker == old(self).worker,
            final(self).worker_count == old(self).worker_count,
    {
        while !self.sender.is_closed() && self.pending_rows == 0
            invariant
                self.is_valid(search, requests),
                self.worker == old(self).worker,
                self.worker_count == old(self).worker_count,
            decreases
                    (if self.sender.closed() {
                        0int
                    } else {
                        self.stride as int + 1
                    }),
        {
            self.request_round(Ghost(search), Ghost(requests));
        }
    }
}

/// Whether `value` is a number whose flag is set, where the first flag is of `first_key`.
pub open spec fn is_seen(seen: Seq<bool>, first_key: int, value: Value) -> bool {
    value matches Value::Integer(key) && first_key <= key < first_key + seen.len() && seen[key
        - first_key]
}

/// Whether `wanted` lists the keys that are allowed: each is allowed, and each allowed key is
/// in the list.
spec fn lists_keys(wanted: Seq<i32>, allowed: AllowedKeys) -> bool {
    &&& forall|i: int| 0 <= i < wanted.len() ==> allowed.has(#[trigger] wanted[i] as int)
    &&& forall|key: i32| #[trigger] allowed.has(key as int) ==> wanted.contains(key)
}

/// Whether the first column of a row has one of `keys`.
spec fn holds_one_of(keys: KeySet) -> spec_fn(Row) -> bool {
    |row: Row| is_allowed_key(keys, row[0])
}

/// Whether the flags `after` are the flags `before` and flags of allowed keys that `rows` hold.
spec fn are_marked_from(
    before: Seq<bool>,
    after: Seq<bool>,
    allowed: AllowedKeys,
    rows: Seq<Row>,
) -> bool {
    &&& after.len() == before.len()
    &&& forall|place: int| 0 <= place < before.len() && #[trigger] before[place] ==> after[place]
    &&& forall|place: int|
        0 <= place < after.len() && #[trigger] after[place] ==> {
            ||| before[place]
            ||| allowed.has(allowed.first_key + place) && rows.contains(
                row_of_key(allowed.first_key + place),
            )
        }
}

/// No flag of a word without bits is set.
proof fn an_empty_word_has_no_flag(place: int)
    requires
        0 <= place < 64,
    ensures
        !has_bit(0u64, place),
{
    let bit = place as u64;
    assert((0u64 >> bit) & 1u64 == 0u64) by (bit_vector)
        requires
            bit < 64,
    ;
}

/// The allowed keys, one after the other. It fails if there are more than one batch holds, or
/// more flags than can be gone through.
fn list_allowed_keys(allowed: &AllowedKeys) -> (result: Result<Vec<i32>, &'static str>)
    ensures
        result matches Ok(wanted) ==> {
            &&& lists_keys(wanted@, *allowed)
            &&& wanted.len() <= MAX_NEW_ROWS
            &&& allowed.flags.words.len() <= MOST_WORDS_OF_WANTED_KEYS
        },
{
    let word_count = allowed.flags.words.len();
    if word_count > MOST_WORDS_OF_WANTED_KEYS {
        return Err("the wanted keys are too far apart");
    }
    let flag_count = word_count * 64;
    let mut wanted: Vec<i32> = Vec::new();
    let mut place: usize = 0;
    while place < flag_count
        invariant
            flag_count == allowed.flags@.len() == word_count * 64,
            word_count == allowed.flags.words.len() <= MOST_WORDS_OF_WANTED_KEYS,
            place <= flag_count,
            wanted.len() <= MAX_NEW_ROWS,
            forall|i: int| 0 <= i < wanted.len() ==> allowed.has(#[trigger] wanted[i] as int),
            forall|key: i32|
                #[trigger] allowed.has(key as int) && key - allowed.first_key < place
                    ==> wanted@.contains(key),
        decreases flag_count - place,
    {
        if place % 64 == 0 && allowed.flags.words[place / 64] == 0 {
            proof {
                assert forall|key: i32|
                    #[trigger] allowed.has(key as int) && key - allowed.first_key < place
                        + 64 implies wanted@.contains(key) by {
                    let other = key - allowed.first_key;
                    if other >= place {
                        an_empty_word_has_no_flag(other % 64);
                        assert(other / 64 == place as int / 64);
                        assert(false);
                    }
                }
            }
            place = place + 64;
        } else {
            if allowed.flags.has(place) {
                let key = allowed.first_key as i64 + place as i64;
                if key <= i32::MAX as i64 {
                    if wanted.len() >= MAX_NEW_ROWS {
                        return Err("more keys are wanted than one batch holds");
                    }
                    let ghost listed = wanted@;
                    wanted.push(key as i32);
                    proof {
                        assert forall|other: i32|
                            #[trigger] allowed.has(other as int) && other - allowed.first_key
                                < place + 1 implies wanted@.contains(other) by {
                            if other - allowed.first_key < place {
                                let i = listed.index_of(other);
                                assert(wanted@[i] == other);
                            } else {
                                assert(wanted@[wanted.len() - 1] == other);
                            }
                        }
                    }
                }
            }
            place = place + 1;
        }
    }
    Ok(wanted)
}

/// Whether the flag of `key` is set.
fn has_seen(seen: &KeyFlags, first_key: i32, key: i32) -> (has: bool)
    requires
        first_key <= key,
    ensures
        has == is_seen(seen@, first_key as int, Value::Integer(key as int)),
{
    seen.has((key as i64 - first_key as i64) as usize)
}

/// The first of `wanted` from `first_unseen` on whose flag is not set, or their count.
fn skip_seen_keys(wanted: &Vec<i32>, seen: &KeyFlags, allowed: &AllowedKeys, first_unseen: usize) -> (next:
    usize)
    requires
        first_unseen <= wanted.len(),
        forall|i: int| 0 <= i < wanted.len() ==> allowed.has(#[trigger] wanted[i] as int),
        forall|i: int|
            0 <= i < first_unseen ==> is_seen(
                seen@,
                allowed.first_key as int,
                Value::Integer(#[trigger] wanted[i] as int),
            ),
    ensures
        first_unseen <= next <= wanted.len(),
        forall|i: int|
            0 <= i < next ==> is_seen(
                seen@,
                allowed.first_key as int,
                Value::Integer(#[trigger] wanted[i] as int),
            ),
{
    let mut next = first_unseen;
    while next < wanted.len()
        invariant
            first_unseen <= next <= wanted.len(),
            forall|i: int| 0 <= i < wanted.len() ==> allowed.has(#[trigger] wanted[i] as int),
            forall|i: int|
                0 <= i < next ==> is_seen(
                    seen@,
                    allowed.first_key as int,
                    Value::Integer(#[trigger] wanted[i] as int),
                ),
        decreases wanted.len() - next,
    {
        assert(allowed.has(wanted[next as int] as int));
        if !has_seen(seen, allowed.first_key, wanted[next]) {
            return next;
        }
        next = next + 1;
    }
    next
}

/// Sets the flag of each allowed key that the rows of `range` hold. The rows of the range
/// follow each other from `first` on in their row group.
fn mark_seen_keys(
    allowed: &AllowedKeys,
    seen: &mut KeyFlags,
    kept: &mut KeptKeys,
    kept_column: &mut KeptColumn,
    memory: &mut DecoderMemory,
    positions: &mut Vec<u32>,
    found: &mut Vec<i32>,
    range: &DecodeRange,
    first: usize,
    count: usize,
    Ghost(keys): Ghost<KeySet>,
) -> (result: Result<(), UnaryError>)
    requires
        allowed.are_keys(keys),
        old(seen)@.len() >= allowed.flags@.len(),
        old(kept).is_valid(keys),
        old(kept_column).is_valid(),
        has_positions_from(*range, first as int, count as int),
        count > 0,
        range.request().columns.len() == 1,
        type_in_range(*range, 0) == Type::Int32,
        forall|i: int| 0 <= i < count ==> (#[trigger] range.requested_rows()[i]).len() == 1,
    ensures
        result is Ok ==> {
            &&& final(kept).is_valid(keys)
            &&& final(kept_column).is_valid()
            &&& are_marked_from(old(seen)@, final(seen)@, *allowed, range.requested_rows())
            &&& forall|i: int|
                0 <= i < count && is_allowed_key(keys, (#[trigger] range.requested_rows()[i])[0])
                    ==> is_seen(
                    final(seen)@,
                    allowed.first_key as int,
                    range.requested_rows()[i][0],
                )
        },
{
    let ghost rows = range.requested_rows();
    let ghost passes = holds_one_of(keys);
    let ghost seen_before = seen@;
    if count > u32::MAX as usize || first > u32::MAX as usize - count {
        return Err(create_error("a row group has more rows than can be counted"));
    }
    proof {
        assert forall|i: int| 0 <= i < count implies (#[trigger] rows[i])[0] == value_in_table(
            *range,
            0,
            first + i,
        ) by {
            a_row_has_the_values_of_its_position(*range, i, 0);
            assert(range.request().positions[range.first_row() + i] == first + i);
        }
    }
    positions.clear();
    found.clear();
    let found_in_pages = find_rows_with_allowed_keys(
        kept,
        &mut memory.pages,
        range,
        0,
        allowed,
        first,
        count,
        positions,
        found,
        Ghost(keys),
        Ghost(rows),
        Ghost(passes),
    )?;
    match found_in_pages {
        Some(all_found) => {
            let ghost indexes = all_found@;
            let found_count = found.len();
            for a in 0..found_count
                invariant
                    found_count == found.len() == indexes.len(),
                    allowed.are_keys(keys),
                    seen@.len() == seen_before.len() >= allowed.flags@.len(),
                    are_passing_positions(indexes, rows, passes, count as int),
                    count == rows.len(),
                    passes == holds_one_of(keys),
                    forall|i: int| 0 <= i < count ==> (#[trigger] rows[i]).len() == 1,
                    forall|i: int|
                        0 <= i < count ==> (#[trigger] rows[i])[0] == value_in_table(
                            *range,
                            0,
                            first + i,
                        ),
                    forall|b: int|
                        0 <= b < indexes.len() ==> value_in_table(*range, 0, first + indexes[b])
                            == Value::Integer(#[trigger] found[b] as int),
                    are_marked_from(seen_before, seen@, *allowed, rows),
                    forall|b: int|
                        0 <= b < a ==> is_seen(
                            seen@,
                            allowed.first_key as int,
                            Value::Integer(#[trigger] found[b] as int),
                        ),
            {
                let key = found[a];
                proof {
                    let i = indexes[a as int] as int;
                    assert(0 <= indexes[a as int] < count && passes(rows[indexes[a as int] as int]));
                    assert(rows[i][0] == Value::Integer(key as int));
                    assert(keys(key as int));
                    assert(allowed.has(key as int));
                    assert(rows[i] =~= row_of_key(key as int));
                    assert(rows.contains(row_of_key(key as int)));
                }
                seen.set((key as i64 - allowed.first_key as i64) as usize);
            }
            proof {
                assert forall|i: int|
                    0 <= i < count && is_allowed_key(keys, (#[trigger] rows[i])[0]) implies is_seen(
                    seen@,
                    allowed.first_key as int,
                    rows[i][0],
                ) by {
                    let position = i as u32;
                    assert(passes(rows[position as int]));
                    assert(indexes.contains(position));
                    let b = indexes.index_of(position);
                    assert(rows[i][0] == Value::Integer(found[b] as int));
                }
            }
        },
        None => {
            if count > MAX_NEW_ROWS {
                return Err(create_error("a range has more rows than a new column can have"));
            }
            let all = find_rows_of_range(Ghost(*range), first, count)?;
            let key_type = Type::Int32;
            let values = read_column_rows(memory, kept_column, range, 0, &key_type, all)?;
            let column = Column::<i32>::new(&values);
            proof {
                assert forall|j: int| 0 <= j < count implies (#[trigger] rows[j])[0] == value_or_null(
                    column@[j],
                ) by {
                    assert(all.position(j) == first + j);
                    assert(value_in_table(*range, 0, all.position(j)) == values.values()[j]);
                }
            }
            for i in 0..count
                invariant
                    column@.len() == count == rows.len(),
                    count <= u32::MAX,
                    allowed.are_keys(keys),
                    seen@.len() == seen_before.len() >= allowed.flags@.len(),
                    forall|j: int| 0 <= j < count ==> (#[trigger] rows[j]).len() == 1,
                    forall|j: int|
                        0 <= j < count ==> (#[trigger] rows[j])[0] == value_or_null(column@[j]),
                    are_marked_from(seen_before, seen@, *allowed, rows),
                    forall|j: int|
                        0 <= j < i && is_allowed_key(keys, (#[trigger] rows[j])[0]) ==> is_seen(
                            seen@,
                            allowed.first_key as int,
                            rows[j][0],
                        ),
            {
                if let Some(key) = column.read(i as u32) {
                    if allowed.has_key(key) {
                        proof {
                            assert(rows[i as int] =~= row_of_key(key as int));
                            assert(rows.contains(row_of_key(key as int)));
                        }
                        seen.set((key as i64 - allowed.first_key as i64) as usize);
                    }
                }
            }
        },
    }
    Ok(())
}

/// A column with the keys of `wanted` whose flag is set, how many they are, and the keys
/// themselves.
fn list_seen_keys(
    wanted: &Vec<i32>,
    seen: &KeyFlags,
    allowed: &AllowedKeys,
    allocator: &mut SlabAllocator,
) -> (result: Result<(ArrayRef, usize, Ghost<Seq<i32>>), UnaryError>)
    requires
        wanted.len() <= MAX_NEW_ROWS,
        forall|i: int| 0 <= i < wanted.len() ==> allowed.has(#[trigger] wanted[i] as int),
    ensures
        result matches Ok((column, count, listed)) ==> {
            let sent_keys = listed@;
            let first_key = allowed.first_key as int;
            &&& column.column_type() == Type::Int32
            &&& column.values().len() == sent_keys.len() == count <= wanted.len()
            &&& forall|j: int|
                0 <= j < sent_keys.len() ==> {
                    &&& column.values()[j] == Value::Integer(#[trigger] sent_keys[j] as int)
                    &&& is_seen(seen@, first_key, Value::Integer(sent_keys[j] as int))
                }
            &&& forall|j: int|
                0 <= j < wanted.len() && is_seen(
                    seen@,
                    first_key,
                    Value::Integer(#[trigger] wanted[j] as int),
                ) ==> sent_keys.contains(wanted[j])
        },
{
    let ghost first_key = allowed.first_key as int;
    let count = wanted.len();
    let mut keys = ColumnBuilder::<i32>::new(allocator, count);
    let ghost mut sent_keys = Seq::<i32>::empty();
    let mut sent_count: usize = 0;
    for i in 0..count
        invariant
            count == wanted.len() <= MAX_NEW_ROWS,
            first_key == allowed.first_key,
            forall|j: int| 0 <= j < wanted.len() ==> allowed.has(#[trigger] wanted[j] as int),
            keys.capacity() == count,
            keys.column_type() == Type::Int32,
            sent_count == sent_keys.len() <= i,
            keys@.len() == sent_keys.len(),
            forall|j: int|
                0 <= j < sent_keys.len() ==> {
                    &&& keys@[j] == Value::Integer(#[trigger] sent_keys[j] as int)
                    &&& is_seen(seen@, first_key, Value::Integer(sent_keys[j] as int))
                },
            forall|j: int|
                0 <= j < i && is_seen(seen@, first_key, Value::Integer(#[trigger] wanted[j] as int))
                    ==> sent_keys.contains(wanted[j]),
    {
        let key = wanted[i];
        assert(allowed.has(wanted[i as int] as int));
        if has_seen(seen, allowed.first_key, key) {
            keys.push(allocator, Some(key))?;
            proof {
                let listed = sent_keys;
                sent_keys = sent_keys.push(key);
                assert forall|j: int|
                    0 <= j < i + 1 && is_seen(
                        seen@,
                        first_key,
                        Value::Integer(#[trigger] wanted[j] as int),
                    ) implies sent_keys.contains(wanted[j]) by {
                    if j < i {
                        let k = listed.index_of(wanted[j]);
                        assert(sent_keys[k] == wanted[j]);
                    } else {
                        assert(sent_keys[sent_keys.len() - 1] == key);
                    }
                }
            }
            sent_count = sent_count + 1;
        }
    }
    Ok((keys.finish(), sent_count, Ghost(sent_keys)))
}

/// The operator of one worker. It is created once the wanted keys are there.
pub struct SeeWantedKeys {
    /// The flags of the wanted keys, as its only item.
    filters: Arc<Vec<AllowedKeys>>,
    /// What is wrong, if the wanted keys could not be listed. Nothing is read then.
    failure: Option<&'static str>,
    /// The wanted keys, one after the other.
    wanted: Vec<i32>,
    /// A flag for each key from `allowed.first_key` on: whether a range held it.
    seen: KeyFlags,
    /// Every key of `wanted` before this place was seen.
    first_unseen: usize,
    /// Whether every wanted key was seen. Ranges are not looked at any more then.
    is_done: bool,
    is_sent: bool,
    rounds: ShareRounds,
    kept: KeptKeys,
    kept_column: KeptColumn,
    memory: DecoderMemory,
    positions: Vec<u32>,
    found: Vec<i32>,
    search: Ghost<KeySearch>,
    /// All that the worker reads.
    requests: Ghost<Seq<Request>>,
    history: Ghost<Seq<Taken<ReadRange, RecordBatch>>>,
}

impl SeeWantedKeys {
    /// The rows of the ranges that were taken.
    spec fn taken_rows(&self) -> Rows {
        rows_of_items(items_taken(self.history@), rows_of_read_range())
    }

    /// What is true of the flags while nothing was sent.
    spec fn marks_seen_keys(&self) -> bool {
        let keys = self.search@.keys;
        let first_key = self.filters@[0].first_key as int;
        &&& self.filters@.len() == 1
        &&& self.filters@[0].are_keys(keys)
        &&& self.kept.is_valid(keys)
        &&& self.kept_column.is_valid()
        &&& self.seen@.len() >= self.filters@[0].flags@.len()
        &&& self.wanted.len() <= MAX_NEW_ROWS
        &&& lists_keys(self.wanted@, self.filters@[0])
        &&& self.first_unseen <= self.wanted.len()
        &&& forall|i: int|
            0 <= i < self.first_unseen ==> is_seen(
                self.seen@,
                first_key,
                Value::Integer(#[trigger] self.wanted[i] as int),
            )
        &&& self.is_done ==> self.first_unseen == self.wanted.len()
        &&& forall|place: int|
            0 <= place < self.seen@.len() && #[trigger] self.seen@[place] ==> {
                &&& self.filters@[0].has(first_key + place)
                &&& self.taken_rows().count(row_of_key(first_key + place)) > 0
            }
        &&& !self.is_done ==> forall|row: Row|
            is_wanted_row(keys, row) && #[trigger] self.taken_rows().count(row) > 0 ==> is_seen(
                self.seen@,
                first_key,
                row[0],
            )
    }

    /// Only a worker can create one. `tables` has the flags of the wanted keys, or nothing if
    /// no key is wanted. The operator asks for the first row groups of `share`.
    pub fn create(
        tables: AllSent<KeyTables>,
        share: WorkerShare,
        Ghost(search): Ghost<KeySearch>,
        Ghost(key_rows): Ghost<Rows>,
    ) -> (operator: Self)
        requires
            share.is_for(search),
            are_all_tables_of(tables@, seq![key_rows], seq![0usize], seq![false]),
            search.keys == keys_in_column(key_rows, 0),
        ensures
            operator.invariant(),
            operator.definition() == share.definition(search),
            operator.history() == Seq::<Taken<ReadRange, RecordBatch>>::empty(),
    {
        let ghost requests = share.sender.requests();
        let ghost rows_of_chains = seq![key_rows];
        let mut rounds = ShareRounds::create(share, Ghost(search));
        let made = tables.as_slice();
        let filters = if made.len() == 1 {
            proof {
                assert(rows_of_chains[0] == key_rows);
                assert(made[0].filters@[0].are_keys(keys_in_column(rows_of_chains[0], 0)));
            }
            made[0].filters.clone()
        } else {
            // The chain has no row, so no key is wanted.
            let allowed = AllowedKeys { first_key: 0, flags: KeyFlags::create(0) };
            proof {
                let keys = search.keys;
                assert(rows_of_chains[0].len() == 0);
                assert forall|key: i32| #[trigger] allowed.has(key as int) == keys(key as int) by {
                    assert forall|other: Row| key_rows.count(other) == 0 by {}
                }
            }
            let mut without_keys: Vec<AllowedKeys> = Vec::new();
            without_keys.push(allowed);
            Arc::new(without_keys)
        };
        assert(filters@.len() == 1 && filters@[0].are_keys(search.keys));
        let (wanted, failure) = match list_allowed_keys(&filters[0]) {
            Ok(wanted) => (wanted, None),
            Err(message) => (Vec::new(), Some(message)),
        };
        let seen = match failure {
            Some(_) => KeyFlags::create(0),
            None => KeyFlags::create(filters[0].flags.words.len() * 64),
        };
        let is_done = wanted.len() == 0;
        if failure.is_some() || is_done {
            rounds.sender.close();
        } else {
            rounds.request_rows(Ghost(search), Ghost(requests));
        }
        let operator = SeeWantedKeys {
            filters,
            failure,
            wanted,
            seen,
            first_unseen: 0,
            is_done,
            is_sent: false,
            rounds,
            kept: KeptKeys::create(),
            kept_column: KeptColumn::create(),
            memory: DecoderMemory::create(),
            positions: Vec::new(),
            found: Vec::new(),
            search: Ghost(search),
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

impl operator::UnarySpecImpl<ReadRange, RecordBatch> for SeeWantedKeys {
    closed spec fn definition(&self) -> OperatorDefinition<ReadRange, RecordBatch> {
        sees_wanted_keys(
            self.search@,
            self.rounds.worker_count as int,
            self.rounds.worker as int,
            self.requests@,
        )
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.rounds.is_valid(self.search@, self.requests@)
        &&& if self.is_sent {
            (sees_wanted_keys(
                self.search@,
                self.rounds.worker_count as int,
                self.rounds.worker as int,
                self.requests@,
            ).allows)(self.history@, true)
        } else {
            let taken = items_taken(self.history@);
            &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            &&& forall|i: int|
                0 <= i < taken.len() ==> is_read_for_share(
                    #[trigger] taken[i],
                    self.rounds.worker_count as int,
                )
            &&& self.failure is None ==> self.marks_seen_keys()
        }
    }

    closed spec fn history(&self) -> Seq<Taken<ReadRange, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<ReadRange, RecordBatch> for SeeWantedKeys {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        read: ReadRange,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost history = self.history@;
        let ghost search = self.search@;
        let ghost requests = self.requests@;
        let ghost taken = read;
        let ghost rows = read.item.requested_rows();
        let WithInfo { info, item: range } = read;
        let worker_count = self.rounds.worker_count;
        if worker_count == 0 || range.metadata().index() % worker_count != info.worker {
            return Err(
                create_error("a range was read by a worker that its row group does not belong to"),
            );
        }
        if let Some(message) = self.failure {
            return Err(create_error(message));
        }
        let (first, count) = find_positions(&range)?;
        if count as u64 > self.rounds.pending_rows {
            return Err(create_error("more rows arrived than were asked for"));
        }
        self.rounds.pending_rows = self.rounds.pending_rows - count as u64;
        proof {
            range_is_from_table(&range);
            assert forall|i: int| 0 <= i < count implies (#[trigger] rows[i]).len() == 1 by {
                let requested = RequestedRow {
                    request: range.request(),
                    index: range.first_row() + i,
                    row: rows[i],
                };
                assert(is_from_table(requested));
            }
        }
        if !self.is_done && count > 0 {
            proof {
                assert(types_of(range) == seq![Type::Int32]);
            }
            mark_seen_keys(
                &self.filters[0],
                &mut self.seen,
                &mut self.kept,
                &mut self.kept_column,
                &mut self.memory,
                &mut self.positions,
                &mut self.found,
                &range,
                first,
                count,
                Ghost(search.keys),
            )?;
            self.first_unseen = skip_seen_keys(
                &self.wanted,
                &self.seen,
                &self.filters[0],
                self.first_unseen,
            );
            if self.first_unseen == self.wanted.len() {
                self.is_done = true;
            }
        }
        if self.is_done {
            if !self.rounds.sender.is_closed() {
                self.rounds.sender.close();
            }
        } else {
            self.rounds.request_rows(Ghost(search), Ghost(requests));
        }
        self.history = Ghost(history.push(Taken { item: taken, sent: Seq::empty() }));
        proof {
            taking_in_goes_on(history, taken);
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
            let taken_before = items_taken(history);
            let taken_after = items_taken(self.history@);
            assert(taken_after.drop_last() =~= taken_before);
            let rows_before = before.taken_rows();
            let rows_after = self.taken_rows();
            assert(rows_after == rows_before.add(rows.to_multiset()));
            assert(is_read_for_share(taken, worker_count as int));
            let first_key = self.filters@[0].first_key as int;
            assert forall|place: int|
                0 <= place < self.seen@.len() && #[trigger] self.seen@[place] implies {
                &&& self.filters@[0].has(first_key + place)
                &&& rows_after.count(row_of_key(first_key + place)) > 0
            } by {
                if !before.seen@[place] {
                    assert(rows.contains(row_of_key(first_key + place)));
                }
            }
            if !self.is_done {
                assert forall|row: Row|
                    is_wanted_row(search.keys, row) && #[trigger] rows_after.count(row)
                        > 0 implies is_seen(self.seen@, first_key, row[0]) by {
                    if rows_before.count(row) > 0 {
                        assert(is_seen(before.seen@, first_key, row[0]));
                    } else {
                        assert(rows.contains(row));
                        let i = rows.index_of(row);
                        assert(is_allowed_key(search.keys, rows[i][0]));
                    }
                }
            }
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

    /// Sends the wanted keys that were seen, in one batch. It fails if a wanted key was not
    /// seen although not every row group of the worker was asked for.
    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost history = self.history@;
        let ghost search = self.search@;
        let ghost requests = self.requests@;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if let Some(message) = self.failure {
            return Err(create_error(message));
        }
        if !self.is_done && !self.rounds.has_whole_share {
            return Err(
                create_error("the scan ended before a wanted key was seen or all of it was read"),
            );
        }
        let ghost first_key = self.filters@[0].first_key as int;
        let ghost taken_rows = self.taken_rows();
        let (column, sent_count, listed) = list_seen_keys(
            &self.wanted,
            &self.seen,
            &self.filters[0],
            &mut self.memory.batches,
        )?;
        let ghost sent_keys = listed@;
        let ghost mut sent = Seq::<RecordBatch>::empty();
        if sent_count > 0 {
            proof {
                // A key was only seen in a range that was taken, so there is one.
                let place = sent_keys[0] - first_key;
                assert(self.seen@[place]);
                assert(taken_rows.count(row_of_key(first_key + place)) > 0);
                assert(history.len() > 0) by {
                    if history.len() == 0 {
                        assert(items_taken(history) =~= Seq::<ReadRange>::empty());
                    }
                }
            }
            let columns = vec![column];
            let batch = RecordBatch::create(columns);
            proof {
                sent = seq![batch];
                assert(batch.column_types() =~= seq![Type::Int32]);
                assert forall|r: int| 0 <= r < batch.rows().len() implies #[trigger] batch.rows()[r]
                    == row_of_key(sent_keys[r] as int) by {
                    assert(batch.rows()[r] =~= row_of_key(sent_keys[r] as int));
                }
            }
            sender.send(batch)?;
            self.history = Ghost(continue_history(history, sent));
            proof {
                assert(sent_between(sent_before, sender.sent()) =~= sent);
                sending_goes_on(history, sent);
                assert(Seq::<RecordBatch>::empty() + sent =~= sent);
                rows_of_one_item(batch, rows_in());
            }
        } else {
            proof {
                assert(sent_between(sent_before, sender.sent()) =~= sent);
            }
        }
        self.is_sent = true;
        proof {
            let keys_wanted = search.keys;
            let sent_rows = rows_of_items(items_sent(self.history@), rows_in());
            assert(items_taken(self.history@) == items_taken(history));
            assert(items_sent(self.history@) =~= sent);
            assert(sent_rows == if sent_count > 0 {
                sent[0].rows().to_multiset()
            } else {
                Multiset::<Row>::empty()
            });
            // The rows that were sent are the keys that were seen.
            assert forall|row: Row| #[trigger] sent_rows.count(row) > 0 implies exists|j: int|
                0 <= j < sent_keys.len() && row == row_of_key(#[trigger] sent_keys[j] as int) by {
                let batch = sent[0];
                assert(batch.rows().contains(row));
                let r = batch.rows().index_of(row);
                assert(row == row_of_key(sent_keys[r] as int));
            }
            assert forall|j: int| 0 <= j < sent_keys.len() implies sent_rows.count(
                row_of_key(#[trigger] sent_keys[j] as int),
            ) > 0 by {
                let batch = sent[0];
                assert(batch.rows()[j] == row_of_key(sent_keys[j] as int));
                assert(batch.rows().contains(row_of_key(sent_keys[j] as int)));
            }
            assert forall|row: Row| #[trigger] sent_rows.count(row) > 0 implies is_wanted_row(
                keys_wanted,
                row,
            ) && taken_rows.count(row) > 0 by {
                let j = choose|j: int|
                    0 <= j < sent_keys.len() && row == row_of_key(#[trigger] sent_keys[j] as int);
                let key = sent_keys[j];
                let place = key - first_key;
                assert(self.seen@[place]);
                assert(self.filters@[0].has(key as int));
                assert(keys_wanted(key as int));
            }
            // Every wanted key that was seen was sent.
            assert forall|row: Row|
                is_wanted_row(keys_wanted, row) && is_seen(
                    self.seen@,
                    first_key,
                    row[0],
                ) implies sent_rows.count(row) > 0 by {
                let key = row[0]->Integer_0;
                assert(self.filters@[0].has((key as i32) as int));
                assert(self.wanted@.contains(key as i32));
                let i = self.wanted@.index_of(key as i32);
                assert(sent_keys.contains(self.wanted[i]));
                let j = sent_keys.index_of(self.wanted[i]);
                assert(row =~= row_of_key(sent_keys[j] as int));
            }
            if before.is_done {
                assert forall|row: Row| #[trigger]
                    is_wanted_row(keys_wanted, row) implies sent_rows.count(row) > 0 by {
                    let key = row[0]->Integer_0;
                    assert(self.filters@[0].has((key as i32) as int));
                    assert(self.wanted@.contains(key as i32));
                    let i = self.wanted@.index_of(key as i32);
                    assert(is_seen(self.seen@, first_key, Value::Integer(self.wanted[i] as int)));
                }
            } else {
                self.rounds.whole_share_is_asked_for(search, requests);
            }
        }
        Ok(true)
    }
}

pub proof fn see_wanted_keys_is_proved()
    ensures
        is_proved::<ReadRange, RecordBatch, SeeWantedKeys>(),
{
}

} // verus!
