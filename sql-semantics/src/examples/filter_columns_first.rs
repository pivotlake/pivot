//! Reads the filtered column of a row group first, and the other columns only
//! for the rows that pass.
//!
//! 1. The query requests the filtered column of every row group. As it arrives,
//!    the operator keeps the values that pass and where they were.
//! 2. When all of it has arrived, the operator requests the other columns of just
//!    those rows.
//! 3. When those arrive, it puts the two side by side and sends them on.

#[cfg(verus_only)]
use super::carry_info::WithInfo;
use super::integer_equals::IntegerEquals;
use super::locate_rows::{LocatedBatch, Location};
#[cfg(verus_only)]
use super::locate_rows::{
    has_requested_types, rows_of_batch, rows_of_batches, rows_of_one_batch,
    rows_of_two_located_lists,
};
use super::passing_rows::find_passing_positions;
use super::pending_reads::TableReads;
#[cfg(verus_only)]
use super::pending_reads::{PendingRead, count_missing};
#[cfg(verus_only)]
use super::query_definition::{QueryDefinition, accepts_table};
#[cfg(verus_only)]
use crate::facts::row_bags::{
    add_all, are_passing_positions, filter_keeps_all, is_ascending, missing_all_rows,
    missing_no_rows, missing_rows, missing_rows_arrive, passing_positions_select_filter,
    put_one_in, rows_at, take_one_out,
};
#[cfg(verus_only)]
use crate::facts::whole_columns::{
    projection_reads_whole_columns, whole_columns_are_picked, whole_columns_have_their_types,
};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::{has_columns, pick_columns};
#[cfg(verus_only)]
use crate::pipeline::operator;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, all_rows, is_proved, items_sent, items_taken,
    nothing_was_sent, sent_between,
};
use crate::pipeline::operator::{Taken, create_error};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, projected_columns};
use crate::scan::request_injector::RequestSender;
#[cfg(verus_only)]
use crate::scan::request_injector::{RequestPlan, select_initial_requests};
use crate::scan::table_reads::Request;
#[cfg(verus_only)]
use crate::scan::table_reads::{
    ReadRequest, RequestedRow, arrive_once, can_be_read, is_from_table, number_rows,
};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, filter, passes_all, read_columns};
use crate::sql::value::Row;
#[cfg(verus_only)]
use crate::sql::value::Rows;
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Projection, Sender, Unary, UnaryError, UnaryFactory,
    UnaryResult, WorkStatus,
};
use parquet_engine::{ParquetTable, QueryRowGroupMetadata, RowSelection};
#[cfg(verus_only)]
use planner::types::Type;
use std::collections::HashMap;
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::std_specs::hash::hash_map_wf;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    vstd::std_specs::hash::group_hash_axioms,
    vstd::set::group_set_lemmas,
};

/// What a request is for.
pub ghost enum ReadFor {
    FilteredColumn { row_group: usize },
    OtherColumns { row_group: usize },
}

pub struct FilterColumnsFirst {
    allocator: SlabAllocator,
    query: IntegerEquals,
    table: Arc<ParquetTable>,
    requests: RequestSender,
    /// What passed so far of the filtered column, by row group. Row groups nothing
    /// arrived of are not in it.
    gathered: HashMap<usize, GatheredValues>,
    /// The passing values of the filtered column, by row group, while the other
    /// columns of their rows are requested.
    kept: HashMap<usize, KeptValues>,
    /// How many row groups the whole filtered column arrived of.
    arrived_count: usize,
    /// What was pending at the start.
    start: Ghost<TableReads<ReadFor>>,
    /// What is pending now.
    now: Ghost<TableReads<ReadFor>>,
    history: Ghost<Seq<Taken<LocatedBatch, RecordBatch>>>,
}

/// The passing values of a row group whose filtered column is still arriving.
struct GatheredValues {
    /// In the order of the row group. The batches can arrive in another one.
    pieces: Vec<Piece>,
    /// The passing values of each piece.
    values: Vec<RecordBatch>,
    /// How many rows are still to arrive.
    rows_left: u32,
}

struct KeptValues {
    values: RecordBatch,
    /// How many rows of the other columns are still to arrive.
    rows_left: u32,
}

/// Where the passing values of one arrived batch are in the row group.
struct Piece {
    first_row: u32,
    /// Where the batch ended.
    end_row: Ghost<int>,
    positions: Vec<u32>,
}

/// The table's columns without the filtered one.
pub open spec fn other_columns(definition: IntegerEquals) -> Seq<usize> {
    Seq::new(
        (definition.column_count - 1) as nat,
        |i: int| if i < definition.column { i as usize } else { (i + 1) as usize },
    )
}

/// What the first request of a row group reads: the filtered column.
pub open spec fn first_columns(definition: IntegerEquals) -> Seq<Expression> {
    read_columns(seq![definition.column])
}

/// What the second one reads: the other columns.
pub open spec fn second_columns(definition: IntegerEquals) -> Seq<Expression> {
    read_columns(other_columns(definition))
}

pub open spec fn passes(definition: IntegerEquals) -> spec_fn(Row) -> bool {
    |row: Row| passes_all(definition.conditions(), row)
}

/// Whether `values` holds the filtered column of `rows`.
spec fn are_filtered_values(
    definition: IntegerEquals,
    values: Seq<Row>,
    rows: Seq<Row>,
) -> bool {
    &&& values.len() == rows.len()
    &&& forall|i: int|
        0 <= i < rows.len() ==> #[trigger] values[i] == pick_columns(
            rows[i],
            seq![definition.column],
        )
}

/// Whether `values` holds the filtered column of the rows from `first_row` on, all of which are
/// in `missing`.
spec fn has_missing_values(
    values: Seq<Row>,
    definition: IntegerEquals,
    rows: Seq<Row>,
    first_row: int,
    missing: Set<int>,
) -> bool {
    forall|i: int|
        0 <= i < values.len() ==> {
            &&& #[trigger] missing.contains(first_row + i)
            &&& values[i] == pick_columns(rows[first_row + i], seq![definition.column])
        }
}

/// Whether a piece is right for the row group with the rows `rows`.
spec fn is_piece(
    definition: IntegerEquals,
    piece: Piece,
    values: Seq<Row>,
    rows: Seq<Row>,
    missing: Set<int>,
) -> bool {
    let positions = piece.positions@;
    &&& piece.first_row < piece.end_row@ <= rows.len()
    &&& forall|row: int|
        piece.first_row <= row < piece.end_row@ ==> !#[trigger] missing.contains(row)
    &&& positions.len() > 0
    &&& is_ascending(positions)
    &&& forall|i: int|
        0 <= i < positions.len() ==> {
            &&& piece.first_row <= #[trigger] positions[i] < piece.end_row@
            &&& passes(definition)(rows[positions[i] as int])
        }
    &&& are_filtered_values(definition, values, rows_at(rows, positions))
}

/// Whether a gathered piece has the row at `position`.
spec fn is_in_pieces(pieces: Seq<Piece>, position: u32) -> bool {
    exists|i: int| 0 <= i < pieces.len() && (#[trigger] pieces[i]).positions@.contains(position)
}

impl GatheredValues {
    /// Whether these are the passing values of the rows that are not missing.
    closed spec fn is_right(
        &self,
        definition: IntegerEquals,
        rows: Seq<Row>,
        missing: Set<int>,
    ) -> bool {
        &&& self.pieces.len() == self.values.len()
        &&& forall|i: int|
            0 <= i < self.values.len() ==> (#[trigger] self.values[i]).column_types() == seq![Type::Int64]
        &&& forall|i: int|
            0 <= i < self.pieces.len() ==> is_piece(
                definition,
                #[trigger] self.pieces[i],
                self.values[i].rows(),
                rows,
                missing,
            )
        &&& forall|i: int, j: int|
            0 <= i < j < self.pieces.len() ==> (#[trigger] self.pieces[i]).end_row@ <= (
            #[trigger] self.pieces[j]).first_row
        &&& forall|position: u32|
            position < rows.len() && !missing.contains(position as int) && #[trigger] passes(
                definition,
            )(rows[position as int]) ==> is_in_pieces(self.pieces@, position)
    }

    /// Adds the passing values of a batch that arrived.
    fn add_batch(
        &mut self,
        allocator: &mut SlabAllocator,
        definition: &IntegerEquals,
        first_row: u32,
        batch: &RecordBatch,
        table_rows: Ghost<Seq<Row>>,
        before: Ghost<Set<int>>,
        after: Ghost<Set<int>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(*definition, table_rows@, before@),
            table_rows@.len() <= u32::MAX,
            batch.rows().len() > 0,
            batch.column_types() == seq![Type::Int64],
            forall|row: int| 0 <= row < table_rows@.len() ==> definition.accepts(
                #[trigger] table_rows@[row],
            ),
            forall|row: int| #[trigger]
                before@.contains(row) ==> 0 <= row < table_rows@.len(),
            has_missing_values(
                batch.rows(),
                *definition,
                table_rows@,
                first_row as int,
                before@,
            ),
            forall|row: int| #[trigger]
                after@.contains(row) <==> before@.contains(row) && !(first_row <= row
                    < first_row + batch.rows().len()),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(*definition, table_rows@, after@)
                &&& final(self).rows_left == old(self).rows_left
            },
    {
        let ghost table_rows = table_rows@;
        let ghost end_row = first_row + batch.rows().len();
        assert(before@.contains(first_row + (batch.rows().len() - 1)));
        let ghost rows = table_rows.subrange(first_row as int, end_row);
        proof {
            assert forall|i: int| 0 <= i < batch.rows().len() implies {
                &&& definition.accepts(#[trigger] rows[i])
                &&& batch.rows()[i] == pick_columns(rows[i], seq![definition.column])
                &&& batch.rows()[i].len() == 1
                &&& batch.rows()[i][0] == rows[i][definition.column as int]
            } by {
                assert(before@.contains(first_row + i));
                assert(definition.accepts(table_rows[first_row + i]));
            }
            assert forall|row: int| first_row <= row < end_row implies #[trigger]
                before@.contains(row) by {
                assert(before@.contains(first_row + (row - first_row)));
            }
        }
        let found = find_passing_positions(definition, batch, 0, Ghost(rows));
        proof {
            assert forall|position: u32|
                first_row <= position < end_row && #[trigger] passes(*definition)(
                    table_rows[position as int],
                ) implies found@.contains((position - first_row) as u32) by {
                assert(rows[(position - first_row) as u32 as int] == table_rows[position as int]);
            }
        }
        if found.is_empty() {
            return Ok(());
        }
        let values = batch.select_rows(allocator, &found)?;
        let positions = add_to_positions(&found, first_row);
        proof {
            assert forall|position: u32|
                first_row <= position < end_row && #[trigger] passes(*definition)(
                    table_rows[position as int],
                ) implies positions@.contains(position) by {
                let i = choose|i: int|
                    0 <= i < found@.len() && found@[i] == (position - first_row) as u32;
                assert(positions@[i] == position);
            }
            assert forall|i: int| 0 <= i < positions.len() implies {
                &&& first_row <= #[trigger] positions[i] < end_row
                &&& table_rows[positions[i] as int] == rows[found[i] as int]
                &&& passes(*definition)(table_rows[positions[i] as int])
            } by {
                assert(found[i] < rows.len());
            }
        }
        self.add_piece(
            first_row,
            positions,
            values,
            Ghost(end_row),
            Ghost(*definition),
            Ghost(table_rows),
            before,
            after,
        );
        Ok(())
    }

    /// Adds the passing values of the rows from `first_row` to `end_row`.
    fn add_piece(
        &mut self,
        first_row: u32,
        positions: Vec<u32>,
        values: RecordBatch,
        end_row: Ghost<int>,
        definition: Ghost<IntegerEquals>,
        rows: Ghost<Seq<Row>>,
        before: Ghost<Set<int>>,
        after: Ghost<Set<int>>,
    )
        requires
            old(self).is_right(definition@, rows@, before@),
            values.column_types() == seq![Type::Int64],
            is_piece(
                definition@,
                Piece { first_row, end_row, positions },
                values.rows(),
                rows@,
                after@,
            ),
            forall|row: int| first_row <= row < end_row@ ==> #[trigger] before@.contains(row),
            forall|row: int| #[trigger]
                after@.contains(row) <==> before@.contains(row) && !(first_row <= row
                    < end_row@),
            forall|position: u32|
                first_row <= position < end_row@ && #[trigger] passes(definition@)(
                    rows@[position as int],
                ) ==> positions@.contains(position),
        ensures
            final(self).is_right(definition@, rows@, after@),
            final(self).rows_left == old(self).rows_left,
    {
        let ghost pieces_before = self.pieces@;
        let ghost values_before = self.values@;
        let mut index: usize = 0;
        while index < self.pieces.len() && self.pieces[index].first_row < first_row
            invariant
                index <= self.pieces.len(),
                forall|i: int|
                    0 <= i < index ==> (#[trigger] self.pieces[i]).first_row < first_row,
            decreases self.pieces.len() - index,
        {
            index += 1;
        }
        let piece = Piece { first_row, end_row, positions };
        let ghost added = piece;
        proof {
            assert forall|i: int| 0 <= i < pieces_before.len() implies if i < index {
                (#[trigger] pieces_before[i]).end_row@ <= first_row
            } else {
                end_row@ <= pieces_before[i].first_row
            } by {
                let other = pieces_before[i];
                assert(is_piece(definition@, other, values_before[i].rows(), rows@, before@));
                if i < index {
                    assert(before@.contains(first_row as int));
                } else {
                    if i > index {
                        assert(pieces_before[index as int].end_row@ <= other.first_row);
                        assert(is_piece(
                            definition@,
                            pieces_before[index as int],
                            values_before[index as int].rows(),
                            rows@,
                            before@,
                        ));
                    }
                    assert(!before@.contains(other.first_row as int));
                }
            }
        }
        self.pieces.insert(index, piece);
        self.values.insert(index, values);
        proof {
            let pieces = self.pieces@;
            assert(pieces[index as int] == added);
            assert forall|i: int| 0 <= i < pieces.len() implies is_piece(
                definition@,
                #[trigger] pieces[i],
                self.values[i].rows(),
                rows@,
                after@,
            ) by {
                if i != index {
                    let old_index = if i < index { i } else { i - 1 };
                    assert(pieces[i] == pieces_before[old_index]);
                    assert(self.values@[i] == values_before[old_index]);
                }
            }
            assert forall|i: int, j: int| 0 <= i < j < pieces.len() implies (
            #[trigger] pieces[i]).end_row@ <= (#[trigger] pieces[j]).first_row by {
                if i != index {
                    assert(pieces[i] == pieces_before[if i < index { i } else { i - 1 }]);
                }
                if j != index {
                    assert(pieces[j] == pieces_before[if j < index { j } else { j - 1 }]);
                }
            }
            assert forall|position: u32|
                position < rows@.len() && !after@.contains(position as int)
                    && #[trigger] passes(definition@)(
                    rows@[position as int],
                ) implies is_in_pieces(pieces, position) by {
                if first_row <= position < end_row@ {
                    assert(pieces[index as int].positions@.contains(position));
                } else {
                    assert(is_in_pieces(pieces_before, position));
                    let i = choose|i: int|
                        0 <= i < pieces_before.len() && (
                        #[trigger] pieces_before[i]).positions@.contains(position);
                    assert(pieces[if i < index { i } else { i + 1 }] == pieces_before[i]);
                }
            }
        }
    }

    /// All passing values of the row group in its order, and where they are.
    fn merge(self, definition: Ghost<IntegerEquals>, rows: Ghost<Seq<Row>>) -> (merged: (
        Vec<u32>,
        RecordBatch,
    ))
        requires
            self.is_right(definition@, rows@, Set::empty()),
            self.pieces.len() > 0,
            rows@.len() <= u32::MAX,
        ensures
            merged.0.len() > 0,
            are_passing_positions(
                merged.0@,
                rows@,
                passes(definition@),
                rows@.len() as int,
            ),
            are_filtered_values(definition@, merged.1.rows(), rows_at(rows@, merged.0@)),
            merged.1.column_types() == seq![Type::Int64],
    {
        let GatheredValues { pieces, values, rows_left } = self;
        let ghost parts = values@.map_values(|batch: RecordBatch| batch.rows());
        let mut positions: Vec<u32> = Vec::new();
        let mut index: usize = 0;
        while index < pieces.len()
            invariant
                index <= pieces.len() == values.len(),
                self.is_right(definition@, rows@, Set::empty()),
                pieces == self.pieces,
                values == self.values,
                parts == values@.map_values(|batch: RecordBatch| batch.rows()),
                index > 0 ==> positions.len() > 0,
                is_ascending(positions@),
                forall|i: int|
                    0 <= i < positions.len() ==> {
                        &&& #[trigger] positions[i] < rows@.len()
                        &&& passes(definition@)(rows@[positions[i] as int])
                        &&& index > 0
                        &&& positions[i] < pieces[index - 1].end_row@
                    },
                forall|position: u32| #[trigger]
                    is_in_pieces(pieces@.take(index as int), position) ==> positions@.contains(
                        position,
                    ),
                are_filtered_values(
                    definition@,
                    parts.take(index as int).flatten_alt(),
                    rows_at(rows@, positions@),
                ),
            decreases pieces.len() - index,
        {
            let ghost earlier = positions@;
            let piece = &pieces[index];
            proof {
                assert(is_piece(
                    definition@,
                    pieces[index as int],
                    values[index as int].rows(),
                    rows@,
                    Set::empty(),
                ));
            }
            positions.extend_from_slice(piece.positions.as_slice());
            proof {
                let taken = pieces@.take(index + 1);
                assert(positions@ =~= earlier + piece.positions@);
                assert forall|position: u32| #[trigger]
                    is_in_pieces(taken, position) implies positions@.contains(position) by {
                    let i = choose|i: int|
                        0 <= i < taken.len() && (#[trigger] taken[i]).positions@.contains(
                            position,
                        );
                    if i == index {
                        let j = choose|j: int|
                            0 <= j < piece.positions@.len() && piece.positions@[j] == position;
                        assert(positions@[earlier.len() + j] == position);
                    } else {
                        assert(pieces@.take(index as int)[i] == taken[i]);
                        assert(is_in_pieces(pieces@.take(index as int), position));
                        let j = choose|j: int| 0 <= j < earlier.len() && earlier[j] == position;
                        assert(positions@[j] == position);
                    }
                }
                assert(parts.take(index + 1).drop_last() =~= parts.take(index as int));
                assert(parts.take(index + 1).last() == values[index as int].rows());
                assert(rows_at(rows@, positions@) =~= rows_at(rows@, earlier) + rows_at(
                    rows@,
                    piece.positions@,
                ));
            }
            index += 1;
        }
        proof {
            assert(parts.take(index as int) =~= parts);
            assert(pieces@.take(index as int) =~= pieces@);
            assert forall|position: u32|
                position < rows@.len() && #[trigger] passes(definition@)(
                    rows@[position as int],
                ) implies positions@.contains(position) by {
                assert(is_in_pieces(pieces@, position));
            }
            ascending_positions_fit(positions@, rows@.len() as int);
        }
        (positions, RecordBatch::concat(values))
    }
}

/// There are at most `end` ascending positions below `end`.
proof fn ascending_positions_fit(positions: Seq<u32>, end: int)
    requires
        is_ascending(positions),
        0 <= end,
        forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] < end,
    ensures
        positions.len() <= end,
    decreases positions.len(),
{
    if positions.len() > 0 {
        let last = positions.last() as int;
        assert forall|i: int| 0 <= i < positions.len() - 1 implies #[trigger] positions.drop_last()[i]
            < last by {
            assert(positions[i] < positions[positions.len() - 1]);
        }
        ascending_positions_fit(positions.drop_last(), last);
    }
}

spec fn look_up<V>(map: Map<usize, V>, key: usize) -> Option<V> {
    if map.contains_key(key) { Some(map[key]) } else { None }
}

/// The table rows a request is for, with all their columns.
pub open spec fn requested_rows(table: Seq<Seq<Row>>, pending: PendingRead) -> Seq<Row> {
    pending.positions.map_values(|position: int| table[pending.row_group][position])
}

/// The output rows that depend on a request: for the filtered column those of the
/// whole row group, as nothing is sent before all of it arrived. For the other
/// columns, those not arrived yet.
pub open spec fn owed_by(
    query: IntegerEquals,
    table: Seq<Seq<Row>>,
    info: ReadFor,
    pending: PendingRead,
) -> Rows {
    let rows = requested_rows(table, pending);
    query.expected_output(
        match info {
            ReadFor::FilteredColumn { .. } => rows.to_multiset(),
            ReadFor::OtherColumns { .. } => missing_rows(rows, pending.missing),
        },
    )
}

pub open spec fn owed(query: IntegerEquals, reads: TableReads<ReadFor>) -> Map<ReadFor, Rows> {
    Map::new(
        reads.pending.dom(),
        |info: ReadFor| owed_by(query, reads.rows(), info, reads.pending[info]),
    )
}

/// Whether a request is for the filtered column of a whole row group.
pub open spec fn is_initial_request(
    query: IntegerEquals,
    table: Seq<Seq<Row>>,
    info: ReadFor,
    pending: PendingRead,
) -> bool {
    let row_count = table[pending.row_group].len();
    &&& 0 <= pending.row_group < table.len()
    &&& info matches ReadFor::FilteredColumn { row_group } && row_group == pending.row_group
    &&& pending.columns == first_columns(query)
    &&& pending.positions == Seq::new(row_count, |position: int| position)
    &&& pending.missing == Set::range(0, row_count as int)
    &&& row_count <= u32::MAX
}

/// Whether a request is for the other columns of exactly the rows of a row group that
/// pass. The operator sends no other requests.
pub open spec fn is_second_request(query: IntegerEquals, request: Request) -> bool {
    let rows = request.row_group_rows();
    let positions = request.positions;
    &&& query.column_count > 1
    &&& request.columns == second_columns(query)
    &&& forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] < positions[j]
    &&& forall|i: int|
        0 <= i < positions.len() ==> 0 <= #[trigger] positions[i] < rows.len() && passes(query)(
            rows[positions[i]],
        )
    &&& forall|position: int|
        0 <= position < rows.len() && #[trigger] passes(query)(rows[position])
            ==> positions.contains(position)
}

/// Sends the rows that pass of the row groups whose filtered column was requested for
/// its worker at the start.
pub ghost struct FilterColumnsFirstDefinition {
    pub query: IntegerEquals,
    pub start: TableReads<ReadFor>,
    /// All that the worker reads until the query ends.
    pub requests: Seq<Request>,
}

impl FilterColumnsFirstDefinition {
    pub open spec fn accepts(&self, earlier: Seq<LocatedBatch>, batch: LocatedBatch) -> bool {
        &&& arrive_once(
            rows_of_batches(earlier.push(batch)).to_multiset(),
            self.requests,
            false,
        )
        &&& has_requested_types(batch)
    }

    pub open spec fn allows(
        &self,
        history: Seq<Taken<LocatedBatch, RecordBatch>>,
        is_finished: bool,
    ) -> bool {
        let arrived = rows_of_batches(items_taken(history)).to_multiset();
        is_finished && arrive_once(arrived, self.requests, true) ==> all_rows(
            items_sent(history),
        ).to_multiset() == add_all(owed(self.query, self.start))
    }

    pub open spec fn definition(self) -> OperatorDefinition<LocatedBatch, RecordBatch> {
        OperatorDefinition {
            accepts: |earlier: Seq<LocatedBatch>, item: LocatedBatch| self.accepts(earlier, item),
            allows: |history: Seq<Taken<LocatedBatch, RecordBatch>>, is_finished: bool|
                self.allows(history, is_finished),
        }
    }
}

/// Whether the worker reads what is pending at the start, and otherwise only requests
/// the operator sends.
pub open spec fn can_start(definition: FilterColumnsFirstDefinition, plan: RequestPlan) -> bool {
    let FilterColumnsFirstDefinition { query, start, requests } = definition;
    &&& accepts_table(query, start.rows())
    &&& query.accepts_types(start.table.column_types())
    &&& plan.table == start.table
    &&& plan.can_follow == (|request: Request| is_second_request(query, request))
    &&& plan.initial_requests.len() <= usize::MAX
    &&& forall|request: Request| #[trigger]
        plan.initial_requests.contains(request) ==> request.columns == first_columns(query)
    &&& forall|info: ReadFor| #[trigger]
        start.pending.contains_key(info) ==> {
            &&& is_initial_request(query, start.rows(), info, start.pending[info])
            &&& plan.initial_requests.contains(start.request(info))
            &&& requests.contains(start.request(info))
        }
    &&& forall|request: Request| #[trigger]
        requests.contains(request) ==> {
            &&& can_be_read(request)
            &&& request.table == start.table
            &&& is_second_request(query, request) || exists|info: ReadFor| #[trigger]
                start.pending.contains_key(info) && start.request(info) == request
        }
}

/// What is pending at the start are different initial requests that the worker takes.
proof fn initial_requests_are_taken(definition: FilterColumnsFirstDefinition, plan: RequestPlan)
    requires
        can_start(definition, plan),
    ensures
        definition.start.pending.dom().len() <= select_initial_requests(
            plan,
            definition.requests,
        ).len() <= usize::MAX,
{
    broadcast use vstd::set::Set::lemma_map_contains;

    let FilterColumnsFirstDefinition { query, start, requests, .. } = definition;
    let pending = start.pending.dom();
    let taken = select_initial_requests(plan, requests);
    let request_of = |info: ReadFor| start.request(info);
    assert forall|info: ReadFor, other: ReadFor|
        pending.contains(info) && pending.contains(other) && #[trigger] request_of(info)
            == #[trigger] request_of(other) implies info == other by {
        assert(is_initial_request(query, start.rows(), info, start.pending[info]));
        assert(is_initial_request(query, start.rows(), other, start.pending[other]));
    }
    vstd::set_lib::lemma_map_size(pending, pending.map(request_of), request_of);
    assert(pending.map(request_of).subset_of(taken)) by {
        assert forall|request: Request| #[trigger]
            pending.map(request_of).contains(request) implies taken.contains(request) by {
            let info = choose|info: ReadFor|
                pending.contains(info) && request == #[trigger] request_of(info);
            assert(start.pending.contains_key(info));
        }
    }
    vstd::set_lib::lemma_len_subset(pending.map(request_of), taken);
    assert(taken.subset_of(plan.initial_requests.to_set()));
    vstd::set_lib::lemma_len_subset(taken, plan.initial_requests.to_set());
    plan.initial_requests.lemma_cardinality_of_set();
}

/// The `i`th row `request` asks for.
spec fn requested_row(request: Request, i: int) -> RequestedRow {
    RequestedRow {
        request,
        index: i,
        row: evaluate_each(request.columns, request.row_group_rows()[request.positions[i]]),
    }
}

spec fn has_arrived(arrived: Multiset<RequestedRow>, request: Request, i: int) -> bool {
    arrived.count(requested_row(request, i)) > 0
}

/// Whether what is pending in `now` is what has to be, once the rows `arrived` came and
/// the operator sent the requests `sent`.
spec fn is_linked(
    definition: FilterColumnsFirstDefinition,
    now: TableReads<ReadFor>,
    sent: Seq<Request>,
    arrived: Multiset<RequestedRow>,
) -> bool {
    let FilterColumnsFirstDefinition { query, start, requests, .. } = definition;
    &&& now.table == start.table
    &&& forall|info: ReadFor| #[trigger]
        now.pending.contains_key(info) ==> {
            let request = now.request(info);
            &&& requests.contains(request)
            &&& info is OtherColumns ==> sent.contains(request)
            &&& !now.pending[info].missing.is_empty()
            &&& forall|i: int|
                0 <= i < request.positions.len() ==> (#[trigger] now.pending[info].missing.contains(
                    i,
                ) <==> !has_arrived(arrived, request, i))
        }
        // Once nothing is pending for it, all of the filtered column arrived.
    &&& forall|info: ReadFor, i: int|
        start.pending.contains_key(info) && !now.pending.contains_key(info) && 0 <= i
            < start.request(info).positions.len() ==> #[trigger] has_arrived(
            arrived,
            start.request(info),
            i,
        )
    &&& forall|info: ReadFor| #[trigger]
        now.pending.contains_key(info) && info is FilteredColumn ==> {
            &&& start.pending.contains_key(info)
            &&& start.request(info) == now.request(info)
        }
        // Nothing arrives for a request that was not sent.
    &&& forall|request: Request, i: int|
        requests.contains(request) && is_second_request(query, request) && !sent.contains(request)
            ==> !#[trigger] has_arrived(arrived, request, i)
    &&& forall|request: Request| #[trigger]
        sent.contains(request) ==> !now.pending.contains_key(
            ReadFor::FilteredColumn { row_group: request.row_group as usize },
        )
}

/// Two requests for the other columns of the same row group are the same one.
proof fn second_requests_are_unique(query: IntegerEquals, first: Request, second: Request)
    requires
        is_second_request(query, first),
        is_second_request(query, second),
        first.table == second.table,
        first.row_group == second.row_group,
    ensures
        first == second,
{
    assert forall|i: int| 0 <= i < first.positions.len() implies second.positions.contains(
        #[trigger] first.positions[i],
    ) by {
        let position = first.positions[i];
        assert(passes(query)(first.row_group_rows()[position]));
        assert(passes(query)(second.row_group_rows()[position]));
    }
    assert forall|i: int| 0 <= i < second.positions.len() implies first.positions.contains(
        #[trigger] second.positions[i],
    ) by {
        let position = second.positions[i];
        assert(passes(query)(second.row_group_rows()[position]));
        assert(passes(query)(first.row_group_rows()[position]));
    }
    ascending_positions_are_unique(first.positions, second.positions);
}

proof fn ascending_positions_are_unique(first: Seq<int>, second: Seq<int>)
    requires
        forall|i: int, j: int| 0 <= i < j < first.len() ==> first[i] < first[j],
        forall|i: int, j: int| 0 <= i < j < second.len() ==> second[i] < second[j],
        forall|i: int| 0 <= i < first.len() ==> second.contains(#[trigger] first[i]),
        forall|i: int| 0 <= i < second.len() ==> first.contains(#[trigger] second[i]),
    ensures
        first == second,
    decreases first.len(),
{
    if first.len() == 0 {
        if second.len() > 0 {
            assert(first.contains(second[0]));
        }
        assert(first =~= second);
    } else {
        assert(second.contains(first[first.len() - 1]));
        assert(first.contains(second[second.len() - 1]));
        let i = second.index_of(first.last());
        let j = first.index_of(second.last());
        assert(first.last() == second.last());
        let (fewer, others) = (first.drop_last(), second.drop_last());
        assert forall|i: int| 0 <= i < fewer.len() implies others.contains(#[trigger] fewer[i]) by {
            assert(second.contains(first[i]));
            assert(others[second.index_of(first[i])] == first[i]);
        }
        assert forall|i: int| 0 <= i < others.len() implies fewer.contains(#[trigger] others[i]) by {
            assert(first.contains(second[i]));
            assert(fewer[first.index_of(second[i])] == second[i]);
        }
        ascending_positions_are_unique(fewer, others);
        assert(first =~= fewer.push(first.last()));
        assert(second =~= others.push(second.last()));
    }
}

proof fn first_columns_are_not_the_second(query: IntegerEquals)
    ensures
        first_columns(query) != second_columns(query),
{
    assert(first_columns(query)[0] == Expression::Column(query.column as int));
    assert(second_columns(query).len() > 0 ==> second_columns(query)[0] != first_columns(query)[0]);
}

/// The first request of a row group and the second are not for the same columns.
proof fn second_request_reads_other_columns(query: IntegerEquals, request: Request)
    requires
        is_second_request(query, request),
    ensures
        request.columns.len() > 0,
        request.columns[0] != Expression::Column(query.column as int),
        request.columns != first_columns(query),
{
}

/// The operator can send the request for the other columns of exactly the rows that
/// pass.
proof fn other_columns_can_be_requested(
    query: IntegerEquals,
    now: TableReads<ReadFor>,
    request: WithInfo<ReadFor, QueryRowGroupMetadata>,
    positions: Seq<u32>,
)
    requires
        query.accepts_types(now.table.column_types()),
        query.column_count > 1,
        request.item.request().table == now.table,
        0 <= request.item.request().row_group < now.rows().len(),
        !now.pending.contains_key(request.info),
        request.item.request().columns == second_columns(query),
        request.item.request().positions == positions.map_values(
            |position: u32| position as int,
        ),
        positions.len() > 0,
        ({
            let rows = now.rows()[request.item.request().row_group as int];
            &&& rows.len() <= u32::MAX
            &&& are_passing_positions(positions, rows, passes(query), rows.len() as int)
        }),
    ensures
        now.can_read(request),
        is_second_request(query, request.item.request()),
        can_be_read(request.item.request()),
        request.item.request().columns != first_columns(query),
{
    let viewed = request.item.request();
    let rows = now.rows()[viewed.row_group];
    assert forall|position: int|
        0 <= position < rows.len() && #[trigger] passes(query)(
            rows[position],
        ) implies viewed.positions.contains(position) by {
        assert(passes(query)(rows[(position as u32) as int]));
        let i = positions.index_of(position as u32);
        assert(viewed.positions[i] == position);
    }
    second_request_reads_other_columns(query, viewed);
}

/// All rows of a new request are owed.
proof fn request_adds_owed_rows(
    query: IntegerEquals,
    now: TableReads<ReadFor>,
    request: WithInfo<ReadFor, QueryRowGroupMetadata>,
    passing: Seq<Row>,
)
    requires
        request.info is OtherColumns,
        !now.pending.contains_key(request.info),
        ({
            let requested = now.after_read_requested(request);
            passing == requested_rows(requested.rows(), requested.pending[request.info])
        }),
        query.expected_output(passing.to_multiset()) == passing.to_multiset(),
    ensures
        add_all(owed(query, now.after_read_requested(request))) == passing.to_multiset().add(
            add_all(owed(query, now)),
        ),
{
    broadcast use vstd::set_lib::range_set_properties;

    let requested = now.after_read_requested(request);
    missing_all_rows(passing, requested.pending[request.info].missing);
    assert(owed(query, requested) =~= owed(query, now).insert(
        request.info,
        passing.to_multiset(),
    ));
    put_one_in(owed(query, now), request.info, passing.to_multiset());
}

/// Whether `row` is the `i`th row of a request the worker reads, and did not arrive
/// before.
spec fn is_new_row(
    requests: Seq<Request>,
    arrived: Multiset<RequestedRow>,
    request: Request,
    i: int,
    row: Row,
) -> bool {
    &&& requests.contains(request)
    &&& 0 <= i < request.positions.len()
    &&& row == requested_row(request, i).row
    &&& !has_arrived(arrived, request, i)
}

/// What it means that a batch is accepted: its rows are of a request the worker reads,
/// are what the table holds, and none of them arrived before.
proof fn accepted_rows_are_new(
    earlier: Seq<LocatedBatch>,
    batch: LocatedBatch,
    requests: Seq<Request>,
)
    requires
        arrive_once(rows_of_batches(earlier.push(batch)).to_multiset(), requests, false),
    ensures
        rows_of_batches(earlier.push(batch)).to_multiset() == rows_of_batches(
            earlier,
        ).to_multiset().add(rows_of_batch(batch).to_multiset()),
        forall|k: int|
            0 <= k < batch.batch.rows().len() ==> is_new_row(
                requests,
                rows_of_batches(earlier).to_multiset(),
                batch.location.request.request(),
                batch.location.first_row + k,
                #[trigger] batch.batch.rows()[k],
            ),
{
    let request = batch.location.request.request();
    let new = rows_of_batch(batch);
    let arrived = rows_of_batches(earlier).to_multiset();
    let after = rows_of_batches(earlier.push(batch)).to_multiset();
    assert(earlier.push(batch) =~= earlier + seq![batch]);
    rows_of_two_located_lists(earlier, seq![batch]);
    rows_of_one_batch(batch);
    vstd::seq_lib::lemma_multiset_commutative(rows_of_batches(earlier), new);
    assert forall|k: int| 0 <= k < batch.batch.rows().len() implies is_new_row(
        requests,
        arrived,
        request,
        batch.location.first_row + k,
        #[trigger] batch.batch.rows()[k],
    ) by {
        let row = new[k];
        assert(new.contains(row));
        assert(new.to_multiset().count(row) > 0);
        assert(after.count(row) == arrived.count(row) + new.to_multiset().count(row));
        assert(is_from_table(row));
        assert(row == requested_row(request, batch.location.first_row + k));
    }
}

/// How the pending requests change when rows arrive.
proof fn link_after_arrival(
    definition: FilterColumnsFirstDefinition,
    now: TableReads<ReadFor>,
    sent: Seq<Request>,
    arrived: Multiset<RequestedRow>,
    info: ReadFor,
    first_row: int,
    rows: Seq<Row>,
)
    requires
        is_linked(definition, now, sent, arrived),
        now.can_arrive(info, first_row, rows),
        forall|i: int| #[trigger]
            now.pending[info].missing.contains(i) ==> 0 <= i < now.pending[info].positions.len(),
        forall|other: ReadFor| #[trigger]
            now.pending.contains_key(other) && other != info ==> now.request(other) != now.request(
                info,
            ),
        forall|other: ReadFor| #[trigger]
            definition.start.pending.contains_key(other) && other != info
                ==> definition.start.request(other) != now.request(info),
        !(info is OtherColumns) ==> !is_second_request(definition.query, now.request(info)),
        forall|other: ReadFor| #[trigger]
            definition.start.pending.contains_key(other) ==> other is FilteredColumn,
    ensures
        is_linked(
            definition,
            now.after_arrival(info, first_row, rows.len()),
            sent,
            arrived.add(number_rows(now.request(info), first_row, rows).to_multiset()),
        ),
{
    let request = now.request(info);
    let after = now.after_arrival(info, first_row, rows.len());
    let new = number_rows(request, first_row, rows);
    let all = arrived.add(new.to_multiset());
    assert forall|i: int| 0 <= i < request.positions.len() implies (has_arrived(all, request, i)
        <==> has_arrived(arrived, request, i) || first_row <= i < first_row + rows.len()) by {
        let row = requested_row(request, i);
        if first_row <= i < first_row + rows.len() {
            assert(now.pending[info].missing.contains(first_row + (i - first_row)));
            assert(new[i - first_row] == row);
            assert(new.contains(row));
        } else if new.contains(row) {
            let k = new.index_of(row);
            assert(new[k].index == i);
        }
    }
    assert forall|other: Request, i: int| other != request implies #[trigger] has_arrived(
        all,
        other,
        i,
    ) == has_arrived(arrived, other, i) by {
        let row = requested_row(other, i);
        if new.contains(row) {
            let k = new.index_of(row);
            assert(new[k].request == other);
        }
    }
    assert forall|other: ReadFor| #[trigger] after.pending.contains_key(other) implies {
        let request = after.request(other);
        &&& definition.requests.contains(request)
        &&& other is OtherColumns ==> sent.contains(request)
        &&& !after.pending[other].missing.is_empty()
        &&& forall|i: int|
            0 <= i < request.positions.len() ==> (#[trigger] after.pending[other].missing.contains(
                i,
            ) <==> !has_arrived(all, request, i))
    } by {
        assert(now.pending.contains_key(other));
        assert(after.request(other) == now.request(other));
        if other == info {
            assert(after.pending[other].missing =~= now.missing_after(
                info,
                first_row,
                rows.len(),
            ));
        } else {
            assert(after.pending[other] == now.pending[other]);
        }
    }
    let start = definition.start;
    assert forall|other: ReadFor, i: int|
        start.pending.contains_key(other) && !after.pending.contains_key(other) && 0 <= i
            < start.request(other).positions.len() implies #[trigger] has_arrived(
        all,
        start.request(other),
        i,
    ) by {
        if other == info {
            assert(!now.missing_after(info, first_row, rows.len()).contains(i));
            if start.request(info) == request {
                assert(now.pending[info].missing.contains(i) <==> !has_arrived(
                    arrived,
                    request,
                    i,
                ));
            }
        } else {
            assert(has_arrived(arrived, start.request(other), i));
        }
    }
    assert forall|other: Request, i: int|
        definition.requests.contains(other) && is_second_request(definition.query, other)
            && !sent.contains(other) implies !#[trigger] has_arrived(all, other, i) by {
        assert(other != request);
        assert(!has_arrived(arrived, other, i));
    }
    assert forall|other: ReadFor| #[trigger]
        after.pending.contains_key(other) && other is FilteredColumn implies {
        &&& start.pending.contains_key(other)
        &&& start.request(other) == after.request(other)
    } by {
        assert(now.pending.contains_key(other));
        assert(after.request(other) == now.request(other));
    }
}

/// How they change when the operator sends a request.
proof fn link_after_request(
    definition: FilterColumnsFirstDefinition,
    now: TableReads<ReadFor>,
    sent: Seq<Request>,
    arrived: Multiset<RequestedRow>,
    request: WithInfo<ReadFor, QueryRowGroupMetadata>,
)
    requires
        is_linked(definition, now, sent, arrived),
        now.can_read(request),
        ({
            let row_group = request.item.request().row_group as usize;
            let viewed = request.item.request();
            &&& request.info == ReadFor::OtherColumns { row_group }
            &&& is_second_request(definition.query, viewed)
            &&& definition.requests.contains(viewed)
            &&& !sent.contains(viewed)
            &&& !now.pending.contains_key(ReadFor::FilteredColumn { row_group })
        }),
        forall|info: ReadFor| #[trigger]
            definition.start.pending.contains_key(info) ==> info is FilteredColumn,
    ensures
        is_linked(
            definition,
            now.after_read_requested(request),
            sent.push(request.item.request()),
            arrived,
        ),
{
    broadcast use vstd::set_lib::range_set_properties;

    let viewed = request.item.request();
    let after = now.after_read_requested(request);
    let all = sent.push(viewed);
    assert(all[sent.len() as int] == viewed);
    assert forall|other: Request| #[trigger] all.contains(other) <==> sent.contains(other) || other
        == viewed by {
        if sent.contains(other) {
            assert(all[sent.index_of(other)] == other);
        }
    }
    assert forall|other: ReadFor| #[trigger] after.pending.contains_key(other) implies {
        let request = after.request(other);
        &&& definition.requests.contains(request)
        &&& other is OtherColumns ==> all.contains(request)
        &&& !after.pending[other].missing.is_empty()
        &&& forall|i: int|
            0 <= i < request.positions.len() ==> (#[trigger] after.pending[other].missing.contains(
                i,
            ) <==> !has_arrived(arrived, request, i))
    } by {
        if other == request.info {
            assert(after.request(other) == viewed);
            assert(after.pending[other].missing.contains(0));
        } else {
            assert(now.pending.contains_key(other));
            assert(after.pending[other] == now.pending[other]);
        }
    }
    assert forall|other: ReadFor| #[trigger]
        after.pending.contains_key(other) && other is FilteredColumn implies {
        &&& definition.start.pending.contains_key(other)
        &&& definition.start.request(other) == after.request(other)
    } by {
        assert(now.pending.contains_key(other));
        assert(after.pending[other] == now.pending[other]);
    }
}

/// The definition returns exactly the rows at the passing positions.
proof fn passing_rows_are_expected(
    definition: IntegerEquals,
    rows: Seq<Row>,
    positions: Seq<u32>,
)
    requires
        rows.len() <= u32::MAX,
        are_passing_positions(positions, rows, passes(definition), rows.len() as int),
    ensures
        definition.expected_output(rows.to_multiset()) == rows_at(rows, positions).to_multiset(),
        definition.expected_output(rows_at(rows, positions).to_multiset()) == rows_at(
            rows,
            positions,
        ).to_multiset(),
{
    passing_positions_select_filter(positions, rows, passes(definition));
    filter_keeps_all(rows_at(rows, positions), passes(definition));
}

/// If nothing was gathered from a row group, none of its rows passes.
proof fn nothing_gathered_is_expected(
    query: IntegerEquals,
    rows: Seq<Row>,
    gathered: GatheredValues,
)
    requires
        rows.len() <= u32::MAX,
        gathered.is_right(query, rows, Set::empty()),
        gathered.pieces.len() == 0,
    ensures
        query.expected_output(rows.to_multiset()) == Multiset::<Row>::empty(),
{
    let nothing = Seq::<u32>::empty();
    assert forall|position: u32|
        position < rows.len() && #[trigger] passes(query)(
            rows[position as int],
        ) implies nothing.contains(position) by {
        assert(is_in_pieces(gathered.pieces@, position));
    }
    passing_rows_are_expected(query, rows, nothing);
    assert(rows_at(rows, nothing).to_multiset() =~= Multiset::empty());
}

/// Rows whose only column is the filtered one are what was kept of them.
proof fn kept_values_are_whole_rows(query: IntegerEquals, kept: Seq<Row>, rows: Seq<Row>)
    requires
        query.column_count == 1,
        are_filtered_values(query, kept, rows),
        forall|i: int| 0 <= i < rows.len() ==> query.accepts(#[trigger] rows[i]),
    ensures
        kept == rows,
{
    assert forall|i: int| 0 <= i < rows.len() implies #[trigger] kept[i] == rows[i] by {
        assert(query.accepts(rows[i]));
        assert(kept[i] =~= rows[i]);
    }
    assert(kept =~= rows);
}

/// Arriving rows are no longer missing, so less is owed.
proof fn arrival_reduces_owed(
    definition: IntegerEquals,
    reads: TableReads<ReadFor>,
    info: ReadFor,
    first_row: int,
    row_count: nat,
)
    requires
        info is OtherColumns,
        forall|i: int|
            0 <= i < row_count ==> #[trigger] reads.pending[info].missing.contains(first_row + i),
        forall|i: int| #[trigger]
            reads.pending[info].missing.contains(i) ==> 0 <= i
                < reads.pending[info].positions.len(),
        0 <= first_row,
        row_count > 0,
    ensures
        ({
            let pending = reads.pending[info];
            let missing = reads.missing_after(info, first_row, row_count);
            let arrived = requested_rows(reads.rows(), pending).skip(first_row).take(
                row_count as int,
            );
            let left = owed_by(
                definition,
                reads.rows(),
                info,
                PendingRead { missing, ..pending },
            );
            &&& owed_by(definition, reads.rows(), info, pending) == left.add(
                definition.expected_output(arrived.to_multiset()),
            )
            &&& missing.is_empty() ==> left == Multiset::<Row>::empty()
        }),
{
    let pending = reads.pending[info];
    let rows = requested_rows(reads.rows(), pending);
    let arrived = rows.skip(first_row).take(row_count as int);
    let missing = reads.missing_after(info, first_row, row_count);
    assert(pending.missing.contains(first_row + (row_count - 1)));
    assert forall|i: int| first_row <= i < first_row + row_count implies #[trigger]
        pending.missing.contains(i) by {
        assert(pending.missing.contains(first_row + (i - first_row)));
    }
    missing_rows_arrive(rows, pending.missing, missing, first_row, first_row + row_count);
    assert(definition.expected_output(missing_rows(rows, missing).add(arrived.to_multiset()))
        =~= definition.expected_output(missing_rows(rows, missing)).add(
        definition.expected_output(arrived.to_multiset()),
    ));
    assert(requested_rows(reads.rows(), PendingRead { missing, ..pending }) =~= rows);
    if missing.is_empty() {
        missing_no_rows(rows, missing);
        assert(definition.expected_output(Multiset::empty()) =~= Multiset::empty());
    }
}

proof fn sent_rows_grow(sent: Seq<RecordBatch>, batch: RecordBatch)
    ensures
        all_rows(sent.push(batch)).to_multiset() == all_rows(sent).to_multiset().add(
            batch.rows().to_multiset(),
        ),
{
    let rows = |batches: Seq<RecordBatch>| batches.map_values(|batch: RecordBatch| batch.rows());
    assert(rows(sent.push(batch)).drop_last() =~= rows(sent));
    assert(all_rows(sent.push(batch)) =~= all_rows(sent) + batch.rows());
    vstd::seq_lib::lemma_multiset_commutative(all_rows(sent), batch.rows());
}

fn list_other_columns(definition: &IntegerEquals) -> (columns: Vec<usize>)
    requires
        definition.column < definition.column_count,
    ensures
        columns@ == other_columns(*definition),
{
    let mut columns: Vec<usize> = Vec::new();
    let mut i: usize = 0;
    while i < definition.column_count - 1
        invariant
            i <= definition.column_count - 1,
            columns@ == other_columns(*definition).take(i as int),
        decreases definition.column_count - i,
    {
        columns.push(if i < definition.column { i } else { i + 1 });
        i += 1;
        assert(columns@ =~= other_columns(*definition).take(i as int));
    }
    assert(other_columns(*definition).take(i as int) =~= other_columns(*definition));
    columns
}

/// Where each column of the table is once the filtered column is put in front of
/// the others.
fn list_joined_positions(definition: &IntegerEquals) -> (columns: Vec<usize>)
    ensures
        columns.len() == definition.column_count,
        forall|i: int|
            0 <= i < columns.len() ==> #[trigger] columns[i] == if i == definition.column {
                0
            } else if i < definition.column {
                i + 1
            } else {
                i
            },
{
    let mut columns: Vec<usize> = Vec::new();
    let mut i: usize = 0;
    while i < definition.column_count
        invariant
            i <= definition.column_count,
            columns.len() == i,
            forall|j: int|
                0 <= j < i ==> #[trigger] columns[j] == if j == definition.column {
                    0
                } else if j < definition.column {
                    j + 1
                } else {
                    j
                },
        decreases definition.column_count - i,
    {
        columns.push(
            if i == definition.column {
                0
            } else if i < definition.column {
                i + 1
            } else {
                i
            },
        );
        i += 1;
    }
    columns
}

/// `first`, `first + 1`, ... for `count` positions.
fn list_positions(first: u32, count: u32) -> (positions: Vec<u32>)
    requires
        count == 0 || first + count <= u32::MAX,
    ensures
        positions.len() == count,
        forall|i: int| 0 <= i < count ==> #[trigger] positions[i] == first + i,
{
    let mut positions: Vec<u32> = Vec::new();
    let mut i: u32 = 0;
    while i < count
        invariant
            i <= count,
            count == 0 || first + count <= u32::MAX,
            positions.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] positions[j] == first + j,
        decreases count - i,
    {
        positions.push(first + i);
        i += 1;
    }
    positions
}

fn add_to_positions(positions: &[u32], offset: u32) -> (moved: Vec<u32>)
    requires
        forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] + offset <= u32::MAX,
    ensures
        moved.len() == positions.len(),
        forall|i: int| 0 <= i < moved.len() ==> #[trigger] moved[i] == positions[i] + offset,
{
    let mut moved: Vec<u32> = Vec::new();
    let mut i: usize = 0;
    while i < positions.len()
        invariant
            i <= positions.len(),
            moved.len() == i,
            forall|j: int|
                0 <= j < positions.len() ==> #[trigger] positions[j] + offset <= u32::MAX,
            forall|j: int| 0 <= j < i ==> #[trigger] moved[j] == positions[j] + offset,
        decreases positions.len() - i,
    {
        assert(positions[i as int] + offset <= u32::MAX);
        moved.push(positions[i] + offset);
        i += 1;
    }
    moved
}

/// What the request a batch is for was sent for.
spec fn info_of_batch(query: IntegerEquals, located: LocatedBatch) -> ReadFor {
    let request = located.location.request.request();
    let row_group = request.row_group as usize;
    if request.columns == first_columns(query) {
        ReadFor::FilteredColumn { row_group }
    } else {
        ReadFor::OtherColumns { row_group }
    }
}

spec fn to_seq(passed: Option<RecordBatch>) -> Seq<RecordBatch> {
    match passed {
        Some(batch) => seq![batch],
        None => Seq::empty(),
    }
}

/// All that was sent once `passed` is sent too.
spec fn sent_after(sent: Seq<RecordBatch>, passed: Option<RecordBatch>) -> Seq<RecordBatch> {
    match passed {
        Some(batch) => sent.push(batch),
        None => sent,
    }
}

impl FilterColumnsFirst {
    /// Whether the operator has what it needs for a pending request.
    closed spec fn knows(&self, reads: TableReads<ReadFor>, info: ReadFor) -> bool {
        let query = self.query;
        let pending = reads.pending[info];
        let table_rows = reads.rows()[pending.row_group];
        let requested = requested_rows(reads.rows(), pending);
        &&& 0 <= pending.row_group < reads.rows().len()
        &&& forall|i: int|
            0 <= i < pending.positions.len() ==> 0 <= #[trigger] pending.positions[i]
                < table_rows.len()
        &&& forall|i: int| #[trigger]
            pending.missing.contains(i) ==> 0 <= i < pending.positions.len()
        &&& match info {
            ReadFor::FilteredColumn { row_group } => {
                &&& row_group == pending.row_group
                &&& !reads.pending.contains_key(ReadFor::OtherColumns { row_group })
                &&& pending.columns == first_columns(query)
                &&& pending.positions == Seq::new(table_rows.len(), |i: int| i)
                &&& table_rows.len() <= u32::MAX
                &&& match look_up(self.gathered@, row_group) {
                    Some(gathered) => {
                        &&& gathered.is_right(query, table_rows, pending.missing)
                        &&& gathered.rows_left == pending.missing.len()
                    },
                    None => forall|i: int|
                        0 <= i < table_rows.len() ==> pending.missing.contains(i),
                }
            },
            ReadFor::OtherColumns { row_group } => {
                &&& row_group == pending.row_group
                &&& pending.columns == second_columns(query)
                &&& self.kept@.contains_key(row_group)
                &&& self.kept@[row_group].rows_left == pending.missing.len()
                &&& are_filtered_values(query, self.kept@[row_group].values.rows(), requested)
                &&& self.kept@[row_group].values.column_types() == seq![Type::Int64]
                &&& forall|i: int|
                    0 <= i < requested.len() ==> passes(query)(#[trigger] requested[i])
            },
        }
    }

    /// Whether the operator has what it needs for every pending request, and
    /// nothing else.
    closed spec fn knows_all(&self, reads: TableReads<ReadFor>) -> bool {
        &&& hash_map_wf(&self.kept)
        &&& hash_map_wf(&self.gathered)
        &&& accepts_table(self.query, reads.rows())
        &&& forall|row_group: usize| #[trigger]
            self.kept@.contains_key(row_group) ==> reads.pending.contains_key(
                ReadFor::OtherColumns { row_group },
            )
        &&& forall|row_group: usize| #[trigger]
            self.gathered@.contains_key(row_group) ==> reads.pending.contains_key(
                ReadFor::FilteredColumn { row_group },
            )
        &&& forall|info: ReadFor| #[trigger]
            reads.pending.contains_key(info) ==> self.knows(reads, info)
    }

    /// Whether the operator knows how many row groups the filtered column is still
    /// pending of, and closed `requests` only when there were none.
    closed spec fn counts_row_groups(&self) -> bool {
        let (start, now) = (self.start@.pending.dom(), self.now@.pending.dom());
        &&& self.arrived_count == start.difference(now).len()
        &&& start.len() <= usize::MAX
        &&& forall|info: ReadFor| #[trigger] start.contains(info) ==> info is FilteredColumn
        &&& forall|info: ReadFor| #[trigger]
            now.contains(info) && info is FilteredColumn ==> {
                &&& start.contains(info)
                &&& !self.requests.closed()
            }
    }

    /// The state between two calls: what was sent, together with what is still
    /// owed, is all that was owed at the start.
    closed spec fn is_consistent_with(&self, sent: Seq<RecordBatch>) -> bool {
        &&& self.knows_all(self.now@)
        &&& self.counts_row_groups()
        &&& all_rows(sent).to_multiset().add(add_all(owed(self.query, self.now@))) == add_all(
            owed(self.query, self.start@),
        )
    }

    /// Whether the operator can send the request for the other columns of a row group.
    closed spec fn can_request_other_columns(&self, row_group: usize) -> bool {
        let query = self.query;
        let plan = self.requests.plan();
        &&& plan.table == self.now@.table
        &&& *self.table == self.now@.table
        &&& query.accepts_types(self.table.column_types())
        &&& plan.can_follow == (|request: Request| is_second_request(query, request))
        &&& forall|request: Request| #[trigger]
            plan.initial_requests.contains(request) ==> request.columns == first_columns(query)
        &&& forall|request: Request| #[trigger]
            self.requests.sent().contains(request) ==> request.row_group != row_group
    }

    /// Whether the operator went from `before` to this once `arrived` was pending: it
    /// sent no request, or `request`.
    closed spec fn went_on_from(
        &self,
        before: Self,
        arrived: TableReads<ReadFor>,
        request: Option<WithInfo<ReadFor, QueryRowGroupMetadata>>,
    ) -> bool {
        &&& self.query == before.query
        &&& self.table == before.table
        &&& self.start == before.start
        &&& self.history == before.history
        &&& self.requests.plan() == before.requests.plan()
        &&& self.requests.requests() == before.requests.requests()
        &&& match request {
            Some(request) => {
                let row_group = request.item.request().row_group as usize;
                let viewed = request.item.request();
                &&& arrived.can_read(request)
                &&& request.info == ReadFor::OtherColumns { row_group }
                &&& is_second_request(self.query, viewed)
                &&& self.requests.requests().contains(viewed)
                &&& !before.requests.sent().contains(viewed)
                &&& !arrived.pending.contains_key(ReadFor::FilteredColumn { row_group })
                &&& self.now@ == arrived.after_read_requested(request)
                &&& self.requests.sent() == before.requests.sent().push(viewed)
            },
            None => {
                &&& self.now@ == arrived
                &&& self.requests.sent() == before.requests.sent()
            },
        }
    }

    /// Keeps the values that pass. Once the whole column arrived, requests the
    /// other columns of their rows.
    fn consume_filtered_column(
        &mut self,
        row_group: usize,
        first_row: u32,
        requested_count: u32,
        batch: RecordBatch,
        sent: Ghost<Seq<RecordBatch>>,
    ) -> (result: Result<Option<RecordBatch>, UnaryError>)
        requires
            old(self).is_consistent_with(sent@),
            batch.column_types() == seq![Type::Int64],
            old(self).can_request_other_columns(row_group),
            ({
                let info = ReadFor::FilteredColumn { row_group };
                &&& old(self).now@.can_arrive(info, first_row as int, batch.rows())
                &&& requested_count == old(self).now@.pending[info].positions.len()
            }),
        ensures
            result matches Ok(passed) ==> {
                &&& final(self).is_consistent_with(sent_after(sent@, passed))
                &&& exists|request: Option<WithInfo<ReadFor, QueryRowGroupMetadata>>| #[trigger]
                    final(self).went_on_from(
                        *old(self),
                        old(self).now@.after_arrival(
                            ReadFor::FilteredColumn { row_group },
                            first_row as int,
                            batch.rows().len(),
                        ),
                        request,
                    )
            },
    {
        let ghost before = self.now@;
        let ghost info = ReadFor::FilteredColumn { row_group };
        let ghost arrived = before.after_arrival(info, first_row as int, batch.rows().len());
        let ghost query = self.query;
        let ghost pending = before.pending[info];
        let ghost table_rows = before.rows()[row_group as int];
        let ghost missing = before.missing_after(info, first_row as int, batch.rows().len());
        let ghost owed_before = owed(query, before);
        let row_count = batch.count_rows();
        proof {
            broadcast use vstd::set_lib::range_set_properties;

            assert(self.knows(before, info));
            assert(requested_rows(before.rows(), pending) =~= table_rows);
            take_one_out(owed_before, info);
            count_missing(before, info, first_row as int, batch.rows().len());
            if !self.gathered@.contains_key(row_group) {
                assert(pending.missing =~= Set::range(0, table_rows.len() as int));
            }
            assert forall|row: int| 0 <= row < table_rows.len() implies query.accepts(
                #[trigger] table_rows[row],
            ) by {
                assert(query.accepts(before.rows()[pending.row_group][row]));
            }
        }
        let mut gathered = match self.gathered.remove(&row_group) {
            Some(gathered) => gathered,
            None => GatheredValues {
                pieces: Vec::new(),
                values: Vec::new(),
                rows_left: requested_count,
            },
        };
        proof {
            assert(self.query == query);
            assert forall|i: int| 0 <= i < batch.rows().len() implies {
                &&& #[trigger] pending.missing.contains(first_row + i)
                &&& batch.rows()[i] == pick_columns(
                    table_rows[first_row + i],
                    seq![query.column],
                )
            } by {
                let row = first_row + i;
                assert(pending.missing.contains(row));
                assert(pending.positions[row] == row);
                assert(batch.rows()[i] == evaluate_each(pending.columns, table_rows[row]));
                assert(query.accepts(table_rows[row]));
                whole_columns_are_picked(seq![query.column], table_rows[row]);
            }
            assert(has_missing_values(
                batch.rows(),
                query,
                table_rows,
                first_row as int,
                pending.missing,
            ));
        }
        gathered.add_batch(
            &mut self.allocator,
            &self.query,
            first_row,
            &batch,
            Ghost(table_rows),
            Ghost(pending.missing),
            Ghost(missing),
        )?;
        gathered.rows_left -= row_count;
        self.now = Ghost(arrived);
        if gathered.rows_left == 0 {
            proof {
                let (start, now) = (self.start@.pending.dom(), before.pending.dom());
                assert(now.contains(info));
                assert(start.difference(arrived.pending.dom()) =~= start.difference(now).insert(
                    info,
                ));
                vstd::set_lib::lemma_len_subset(start.difference(arrived.pending.dom()), start);
                missing.lemma_len0_is_empty();
                assert(missing =~= Set::empty());
                assert(owed(query, arrived) =~= owed_before.remove(info));
                assert forall|other: ReadFor| #[trigger]
                    arrived.pending.contains_key(other) implies self.knows(arrived, other) by {
                    assert(old(self).knows(before, other));
                }
            }
            self.arrived_count += 1;
            let ghost waiting = *self;
            let passed = self.request_other_columns(row_group, gathered, sent);
            proof {
                let request = choose|request: Option<WithInfo<ReadFor, QueryRowGroupMetadata>>| #[trigger]
                    self.went_on_from(waiting, arrived, request);
                assert(self.went_on_from(*old(self), arrived, request));
            }
            Ok(passed)
        } else {
            self.gathered.insert(row_group, gathered);
            proof {
                assert(!missing.is_empty()) by {
                    if missing.is_empty() {
                        assert(missing =~= Set::empty());
                    }
                }
                assert(requested_rows(arrived.rows(), arrived.pending[info]) =~= table_rows);
                assert(owed(query, arrived) =~= owed_before);
                assert(arrived.pending.dom() =~= before.pending.dom());
                assert(self.knows(arrived, info));
                assert forall|other: ReadFor| #[trigger]
                    arrived.pending.contains_key(other) implies self.knows(arrived, other) by {
                    if other != info {
                        assert(old(self).knows(before, other));
                    }
                }
                assert(self.went_on_from(*old(self), arrived, None));
            }
            Ok(None)
        }
    }

    /// Requests the other columns of the rows that pass, once all passing values of
    /// a row group are gathered. Returns the values if there is no other column.
    fn request_other_columns(
        &mut self,
        row_group: usize,
        gathered: GatheredValues,
        sent: Ghost<Seq<RecordBatch>>,
    ) -> (passed: Option<RecordBatch>)
        requires
            old(self).knows_all(old(self).now@),
            old(self).counts_row_groups(),
            !old(self).requests.closed(),
            old(self).can_request_other_columns(row_group),
            row_group < old(self).now@.rows().len(),
            !old(self).now@.pending.contains_key(ReadFor::FilteredColumn { row_group }),
            !old(self).now@.pending.contains_key(ReadFor::OtherColumns { row_group }),
            ({
                let query = old(self).query;
                let now = old(self).now@;
                let rows = now.rows()[row_group as int];
                &&& rows.len() <= u32::MAX
                &&& gathered.is_right(query, rows, Set::empty())
                &&& all_rows(sent@).to_multiset().add(
                    query.expected_output(rows.to_multiset()).add(add_all(owed(query, now))),
                ) == add_all(owed(query, old(self).start@))
            }),
        ensures
            final(self).is_consistent_with(sent_after(sent@, passed)),
            exists|request: Option<WithInfo<ReadFor, QueryRowGroupMetadata>>| #[trigger]
                final(self).went_on_from(*old(self), old(self).now@, request),
    {
        hide(passes_all);
        hide(filter);

        let ghost query = self.query;
        let ghost now = self.now@;
        let ghost table_rows = now.rows()[row_group as int];
        let ghost owed_now = owed(query, now);
        if gathered.pieces.is_empty() {
            proof {
                nothing_gathered_is_expected(query, table_rows, gathered);
                assert(query.expected_output(table_rows.to_multiset()).add(add_all(owed_now))
                    =~= add_all(owed_now));
                assert(self.went_on_from(*old(self), now, None));
            }
            return None;
        }
        let (positions, kept) = gathered.merge(Ghost(query), Ghost(table_rows));
        let ghost passing = rows_at(table_rows, positions@);
        proof {
            passing_rows_are_expected(query, table_rows, positions@);
            assert forall|i: int| 0 <= i < passing.len() implies {
                &&& query.accepts(#[trigger] passing[i])
                &&& passes(query)(passing[i])
            } by {
                assert(query.accepts(now.rows()[row_group as int][positions[i] as int]));
            }
            assert(query.accepts(passing[0]));
        }
        if self.query.column_count == 1 {
            proof {
                kept_values_are_whole_rows(query, kept.rows(), passing);
                sent_rows_grow(sent@, kept);
                let sent = all_rows(sent@).to_multiset();
                assert(sent.add(passing.to_multiset()).add(add_all(owed_now)) =~= sent.add(
                    passing.to_multiset().add(add_all(owed_now)),
                ));
                assert(self.went_on_from(*old(self), now, None));
            }
            return Some(kept);
        }
        self.keep_values_and_request(row_group, positions, kept, sent);
        None
    }

    /// Requests the other columns of the rows at `positions`, and keeps their values in the
    /// filtered column until those arrive.
    fn keep_values_and_request(
        &mut self,
        row_group: usize,
        positions: Vec<u32>,
        kept: RecordBatch,
        sent: Ghost<Seq<RecordBatch>>,
    )
        requires
            old(self).knows_all(old(self).now@),
            old(self).counts_row_groups(),
            !old(self).requests.closed(),
            old(self).can_request_other_columns(row_group),
            old(self).query.column < old(self).query.column_count,
            old(self).query.column_count > 1,
            old(self).query.accepts_types(old(self).now@.table.column_types()),
            row_group < old(self).now@.rows().len(),
            !old(self).now@.pending.contains_key(ReadFor::FilteredColumn { row_group }),
            !old(self).now@.pending.contains_key(ReadFor::OtherColumns { row_group }),
            positions.len() > 0,
            kept.column_types() == seq![Type::Int64],
            ({
                let query = old(self).query;
                let now = old(self).now@;
                let rows = now.rows()[row_group as int];
                let passing = rows_at(rows, positions@);
                &&& rows.len() <= u32::MAX
                &&& are_passing_positions(positions@, rows, passes(query), rows.len() as int)
                &&& are_filtered_values(query, kept.rows(), passing)
                &&& query.expected_output(passing.to_multiset()) == passing.to_multiset()
                &&& all_rows(sent@).to_multiset().add(
                    passing.to_multiset().add(add_all(owed(query, now))),
                ) == add_all(owed(query, old(self).start@))
            }),
        ensures
            final(self).is_consistent_with(sent@),
            exists|request: Option<WithInfo<ReadFor, QueryRowGroupMetadata>>| #[trigger]
                final(self).went_on_from(*old(self), old(self).now@, request),
    {
        hide(passes_all);
        hide(filter);

        let ghost query = self.query;
        let ghost now = self.now@;
        let ghost passing = rows_at(now.rows()[row_group as int], positions@);
        let columns = list_other_columns(&self.query);
        let _ = kept.count_rows();
        let rows_left = positions.len() as u32;
        let projection = Projection { column_indices: columns, extracts: Vec::new() };
        proof {
            projection_reads_whole_columns(&projection);
        }
        let request = QueryRowGroupMetadata::new(
            &self.table,
            row_group,
            RowSelection::Indices(positions.into()),
            Arc::new(projection),
        );
        let ghost info = ReadFor::OtherColumns { row_group };
        let ghost request_with_info = WithInfo { info, item: request };
        let ghost requested = now.after_read_requested(request_with_info);
        proof {
            let viewed = request.request();
            assert(viewed.positions =~= positions@.map_values(|position: u32| position as int));
            other_columns_can_be_requested(query, now, request_with_info, positions@);
        }
        self.requests.send(request);
        self.kept.insert(row_group, KeptValues { values: kept, rows_left });
        self.now = Ghost(requested);
        proof {
            broadcast use vstd::set_lib::range_set_properties;

            let rows = requested_rows(requested.rows(), requested.pending[info]);
            assert(rows =~= passing);
            let start = self.start@.pending.dom();
            assert(start.difference(requested.pending.dom()) =~= start.difference(
                now.pending.dom(),
            ));
            request_adds_owed_rows(query, now, request_with_info, passing);
            assert(self.knows(requested, info));
            assert forall|other: ReadFor| #[trigger]
                requested.pending.contains_key(other) implies self.knows(requested, other) by {
                if other != info {
                    assert(old(self).knows(now, other));
                }
            }
            assert(self.went_on_from(*old(self), now, Some(request_with_info)));
        }
    }

    /// Puts the kept values next to the columns that arrived.
    fn consume_other_columns(
        &mut self,
        row_group: usize,
        first_row: u32,
        batch: RecordBatch,
        sent: Ghost<Seq<RecordBatch>>,
    ) -> (result: Result<RecordBatch, UnaryError>)
        requires
            old(self).is_consistent_with(sent@),
            old(self).query.accepts_types(old(self).now@.table.column_types()),
            batch.column_types() == pick_columns(
                old(self).now@.table.column_types(),
                other_columns(old(self).query),
            ),
            old(self).now@.can_arrive(
                ReadFor::OtherColumns { row_group },
                first_row as int,
                batch.rows(),
            ),
        ensures
            result matches Ok(passed) ==> {
                &&& final(self).is_consistent_with(sent@.push(passed))
                &&& final(self).went_on_from(
                    *old(self),
                    old(self).now@.after_arrival(
                        ReadFor::OtherColumns { row_group },
                        first_row as int,
                        batch.rows().len(),
                    ),
                    None,
                )
            },
    {
        let ghost before = self.now@;
        let ghost info = ReadFor::OtherColumns { row_group };
        let ghost arrived = before.after_arrival(info, first_row as int, batch.rows().len());
        let ghost missing = before.missing_after(info, first_row as int, batch.rows().len());
        let ghost query = self.query;
        let ghost pending = before.pending[info];
        let ghost requested = requested_rows(before.rows(), pending);
        let ghost rows = requested.skip(first_row as int).take(batch.rows().len() as int);
        let ghost owed_before = owed(query, before);
        assert(self.knows(before, info));
        let KeptValues { values: kept, rows_left } = self.kept.remove(&row_group).unwrap();
        let _ = kept.count_rows();
        let row_count = batch.count_rows();
        proof {
            assert(pending.missing.contains(first_row + (batch.rows().len() - 1)));
            count_missing(before, info, first_row as int, batch.rows().len());
            arrival_reduces_owed(
                query,
                before,
                info,
                first_row as int,
                batch.rows().len(),
            );
            assert forall|i: int| 0 <= i < batch.rows().len() implies {
                &&& #[trigger] rows[i] == requested[first_row + i]
                &&& query.accepts(rows[i])
                &&& passes(query)(rows[i])
                &&& kept.rows()[first_row + i] == pick_columns(rows[i], seq![query.column])
                &&& batch.rows()[i] == pick_columns(rows[i], other_columns(query))
            } by {
                assert(pending.missing.contains(first_row + i));
                let position = pending.positions[first_row + i];
                assert(query.accepts(before.rows()[pending.row_group][position]));
                assert(passes(query)(requested[first_row + i]));
                whole_columns_are_picked(other_columns(query), rows[i]);
            }
        }
        let kept_part = kept.select_rows(
            &mut self.allocator,
            &list_positions(first_row, row_count),
        )?;
        let joined = kept_part.join_columns(&batch);
        let table_order = list_joined_positions(&self.query);
        proof {
            assert forall|i: int| 0 <= i < joined.rows().len() implies {
                &&& #[trigger] joined.rows()[i] == pick_columns(rows[i], seq![query.column])
                    + pick_columns(rows[i], other_columns(query))
                &&& joined.rows()[i].len() == query.column_count
            } by {
                assert(query.accepts(rows[i]));
            }
            assert forall|i: int| 0 <= i < joined.rows().len() implies has_columns(
                #[trigger] joined.rows()[i],
                table_order@,
            ) by {}
        }
        let result = joined.project(&table_order).unwrap();
        proof {
            assert(result.rows() =~= rows) by {
                assert forall|i: int| 0 <= i < rows.len() implies #[trigger] result.rows()[i]
                    == rows[i] by {
                    assert(query.accepts(rows[i]));
                    assert(joined.rows()[i].len() == query.column_count);
                    assert(result.rows()[i] =~= rows[i]);
                }
            }
            filter_keeps_all(rows, passes(query));
            sent_rows_grow(sent@, result);
        }
        let rows_left = rows_left - row_count;
        if rows_left > 0 {
            self.kept.insert(row_group, KeptValues { values: kept, rows_left });
        }
        self.now = Ghost(arrived);
        proof {
            let owed_now = owed(query, arrived);
            let start = self.start@.pending.dom();
            assert(start.difference(arrived.pending.dom()) =~= start.difference(
                before.pending.dom(),
            ));
            take_one_out(owed_before, info);
            assert(owed_now.remove(info) =~= owed_before.remove(info));
            if rows_left == 0 {
                missing.lemma_len0_is_empty();
                assert(owed_now =~= owed_now.remove(info));
            } else {
                assert(!missing.is_empty()) by {
                    if missing.is_empty() {
                        assert(missing =~= Set::empty());
                    }
                }
                take_one_out(owed_now, info);
            }
            assert(all_rows(sent@.push(result)).to_multiset().add(add_all(owed_now)) =~= all_rows(
                sent@,
            ).to_multiset().add(add_all(owed_before)));
            assert forall|other: ReadFor| #[trigger]
                arrived.pending.contains_key(other) implies self.knows(arrived, other) by {
                assert(old(self).knows(before, other));
                if other == info {
                    assert(requested_rows(arrived.rows(), arrived.pending[info]) =~= requested);
                }
            }
        }
        Ok(result)
    }

    spec fn defined_as(&self) -> FilterColumnsFirstDefinition {
        FilterColumnsFirstDefinition {
            query: self.query,
            start: self.start@,
            requests: self.requests.requests(),
        }
    }

    pub fn create(
        query: IntegerEquals,
        table: Arc<ParquetTable>,
        requests: RequestSender,
        start: Ghost<TableReads<ReadFor>>,
    ) -> (operator: Self)
        requires
            can_start(
                FilterColumnsFirstDefinition {
                    query,
                    start: start@,
                    requests: requests.requests(),
                },
                requests.plan(),
            ),
            *table == start@.table,
            requests.sent().len() == 0,
            !requests.closed(),
        ensures
            operator.invariant(),
            operator.definition() == (FilterColumnsFirstDefinition {
                query,
                start: start@,
                requests: requests.requests(),
            }).definition(),
            operator.history() == Seq::<Taken<LocatedBatch, RecordBatch>>::empty(),
    {
        let operator = FilterColumnsFirst {
            allocator: SlabAllocator::new(false),
            query,
            table,
            requests,
            gathered: HashMap::new(),
            kept: HashMap::new(),
            arrived_count: 0,
            start,
            now: start,
            history: Ghost(Seq::empty()),
        };
        proof {
            broadcast use vstd::set_lib::range_set_properties;

            initial_requests_are_taken(operator.defined_as(), requests.plan());
            let start = start@;
            let history = operator.history@;
            assert(start.pending.dom().difference(start.pending.dom()) =~= Set::empty());
            assert forall|info: ReadFor| #[trigger]
                start.pending.contains_key(info) implies operator.knows(start, info) by {
                assert(is_initial_request(query, start.rows(), info, start.pending[info]));
            }
            assert(items_sent(history) =~= Seq::empty());
            assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
            assert(all_rows(Seq::<RecordBatch>::empty()).to_multiset().add(add_all(owed(query, start)))
                =~= add_all(owed(query, start)));
            let arrived = rows_of_batches(items_taken(history)).to_multiset();
            assert(rows_of_batches(items_taken(history)) =~= Seq::empty());
            assert(arrived =~= Multiset::empty());
            assert forall|info: ReadFor| #[trigger] start.pending.contains_key(info) implies {
                let request = start.request(info);
                &&& !start.pending[info].missing.is_empty()
                &&& forall|i: int|
                    0 <= i < request.positions.len() ==> (
                    #[trigger] start.pending[info].missing.contains(i) <==> !has_arrived(
                        arrived,
                        request,
                        i,
                    ))
            } by {
                assert(is_initial_request(query, start.rows(), info, start.pending[info]));
                assert(can_be_read(start.request(info)));
                assert(start.pending[info].missing.contains(0));
            }
            assert(is_linked(
                operator.defined_as(),
                start,
                operator.requests.sent(),
                arrived,
            ));
        }
        operator
    }

    /// Once all rows arrived, nothing is pending, so all that was owed was sent.
    proof fn all_is_sent_at_the_end(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), true),
    {
        let arrived = rows_of_batches(items_taken(self.history@)).to_multiset();
        let requests = self.requests.requests();
        let now = self.now@;
        if arrive_once(arrived, requests, true) {
            assert forall|info: ReadFor| !#[trigger] now.pending.contains_key(info) by {
                if now.pending.contains_key(info) {
                    assert(self.knows(now, info));
                    let missing = now.pending[info].missing;
                    let request = now.request(info);
                    let i = choose|i: int| missing.contains(i);
                    assert(missing.contains(i)) by {
                        if forall|i: int| !missing.contains(i) {
                            assert(missing =~= Set::empty());
                        }
                    }
                    let row = requested_row(request, i);
                    assert(requests.contains(row.request) && is_from_table(row));
                    assert(arrived.count(row) == 1);
                    assert(has_arrived(arrived, request, i));
                }
            }
            let owed_now = owed(self.query, now);
            assert(owed_now.dom() =~= Set::empty());
            let sent = all_rows(items_sent(self.history@)).to_multiset();
            assert(sent.add(add_all(owed_now)) =~= sent);
        }
    }

    /// Notes that `batch` was taken in, and what was sent for it.
    proof fn take_in(
        history: Seq<Taken<LocatedBatch, RecordBatch>>,
        batch: LocatedBatch,
        sent: Seq<RecordBatch>,
    )
        ensures
            ({
                let after = history.push(Taken { item: batch, sent });
                &&& items_taken(after) == items_taken(history).push(batch)
                &&& items_sent(after) == items_sent(history) + sent
            }),
    {
        let after = history.push(Taken { item: batch, sent });
        let sent_of = |taken: Taken<LocatedBatch, RecordBatch>| taken.sent;
        assert(items_taken(after) =~= items_taken(history).push(batch));
        assert(after.map_values(sent_of).drop_last() =~= history.map_values(sent_of));
    }

    /// The columns that a batch was read from say which request it is for.
    proof fn columns_tell_the_request(&self, located: LocatedBatch, projection: &Projection)
        requires
            self.invariant(),
            (self.definition().accepts)(items_taken(self.history()), located),
            located.batch.rows().len() > 0,
            projected_columns(*projection) == located.location.request.request().columns,
        ensures
            projection.column_indices@ == seq![self.query.column]
                <==> located.location.request.request().columns == first_columns(self.query),
    {
        let earlier = items_taken(self.history@);
        let requests = self.requests.requests();
        let arrived = rows_of_batches(earlier).to_multiset();
        let request = located.location.request.request();
        let start = self.start@;
        accepted_rows_are_new(earlier, located, requests);
        assert(is_new_row(
            requests,
            arrived,
            request,
            located.location.first_row + 0,
            located.batch.rows()[0],
        ));
        let read = projected_columns(*projection);
        assert(projection.column_indices@.len() == read.len());
        if is_second_request(self.query, request) {
            second_request_reads_other_columns(self.query, request);
            if projection.column_indices@ == seq![self.query.column] {
                assert(read[0] == second_columns(self.query)[0]);
            }
        } else {
            let first = choose|info: ReadFor| #[trigger]
                start.pending.contains_key(info) && start.request(info) == request;
            assert(is_initial_request(self.query, start.rows(), first, start.pending[first]));
            assert(read[0] == first_columns(self.query)[0]);
            assert(projection.column_indices@ =~= seq![self.query.column]);
        }
    }

    /// What is pending for the rows of a batch that was accepted.
    proof fn accepted_rows_can_arrive(&self, located: LocatedBatch, info: ReadFor)
        requires
            self.invariant(),
            (self.definition().accepts)(items_taken(self.history()), located),
            located.batch.rows().len() > 0,
            located.location.request.request().row_group <= usize::MAX,
            info == info_of_batch(self.query, located),
            info is OtherColumns ==> self.kept@.contains_key(
                located.location.request.request().row_group as usize,
            ),
        ensures
            self.now@.can_arrive(
                info,
                located.location.first_row as int,
                located.batch.rows(),
            ),
            self.now@.request(info) == located.location.request.request(),
            info is FilteredColumn ==> !is_second_request(self.query, self.now@.request(info)),
    {
        let earlier = items_taken(self.history@);
        let requests = self.requests.requests();
        let arrived = rows_of_batches(earlier).to_multiset();
        let request = located.location.request.request();
        let first_row = located.location.first_row;
        let rows = located.batch.rows();
        let (start, now) = (self.start@, self.now@);
        accepted_rows_are_new(earlier, located, requests);
        assert(is_new_row(requests, arrived, request, first_row + 0, rows[0]));
        assert(can_be_read(request));
        if request.columns == first_columns(self.query) {
            if is_second_request(self.query, request) {
                second_request_reads_other_columns(self.query, request);
            }
            let first = choose|info: ReadFor| #[trigger]
                start.pending.contains_key(info) && start.request(info) == request;
            assert(is_initial_request(self.query, start.rows(), first, start.pending[first]));
            assert(first == info);
            if !now.pending.contains_key(info) {
                assert(has_arrived(arrived, start.request(info), first_row + 0));
            }
        } else {
            assert(now.pending.contains_key(info));
            assert(self.knows(now, info));
            if !is_second_request(self.query, request) {
                let first = choose|info: ReadFor| #[trigger]
                    start.pending.contains_key(info) && start.request(info) == request;
                assert(is_initial_request(self.query, start.rows(), first, start.pending[first]));
            }
            let pending = now.request(info);
            assert(requests.contains(pending));
            if !is_second_request(self.query, pending) {
                let first = choose|info: ReadFor| #[trigger]
                    start.pending.contains_key(info) && start.request(info) == pending;
                assert(is_initial_request(self.query, start.rows(), first, start.pending[first]));
                second_request_reads_other_columns(self.query, request);
            }
            second_requests_are_unique(self.query, request, pending);
        }
        assert(now.request(info) == request);
        assert forall|k: int| 0 <= k < rows.len() implies {
            &&& #[trigger] now.pending[info].missing.contains(first_row + k)
            &&& rows[k] == evaluate_each(
                now.pending[info].columns,
                now.rows()[now.pending[info].row_group][now.pending[info].positions[first_row + k]],
            )
        } by {
            assert(is_new_row(requests, arrived, request, first_row + k, rows[k]));
        }
    }

    /// Takes in a batch. Returns the rows to send, if there are any.
    fn handle_batch(
        &mut self,
        located: LocatedBatch,
    ) -> (result: Result<Option<RecordBatch>, UnaryError>)
        requires
            old(self).invariant(),
            (old(self).definition().accepts)(items_taken(old(self).history()), located),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& final(self).history() == old(self).history().push(
                    Taken { item: located, sent: to_seq(result->Ok_0) },
                )
            },
    {
        if located.batch.count_rows() == 0 {
            let ghost before = *self;
            self.history = Ghost(before.history@.push(Taken { item: located, sent: Seq::empty() }));
            proof {
                Self::empty_batch_changes_nothing(before, *self, located);
            }
            return Ok(None);
        }
        self.handle_rows(located)
    }

    /// Handles a batch that has rows.
    fn handle_rows(
        &mut self,
        located: LocatedBatch,
    ) -> (result: Result<Option<RecordBatch>, UnaryError>)
        requires
            old(self).invariant(),
            located.batch.rows().len() > 0,
            (old(self).definition().accepts)(items_taken(old(self).history()), located),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& final(self).history() == old(self).history().push(
                    Taken { item: located, sent: to_seq(result->Ok_0) },
                )
            },
    {
        let projection = located.location.request.projection();
        proof {
            self.columns_tell_the_request(located, &**projection);
        }
        let columns = projection.column_indices.as_slice();
        if columns.len() == 1 && columns[0] == self.query.column {
            assert(columns@ =~= seq![self.query.column]);
            return self.handle_filtered_column(located);
        }
        let row_group = located.location.request.index();
        if !self.kept.contains_key(&row_group) {
            return Err(create_error("rows came back that were not asked for"));
        }
        self.handle_other_columns(located)
    }

    fn handle_filtered_column(&mut self, located: LocatedBatch) -> (result: Result<
        Option<RecordBatch>,
        UnaryError,
    >)
        requires
            old(self).invariant(),
            located.batch.rows().len() > 0,
            (old(self).definition().accepts)(items_taken(old(self).history()), located),
            located.location.request.request().columns == first_columns(old(self).query),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& final(self).history() == old(self).history().push(
                    Taken { item: located, sent: to_seq(result->Ok_0) },
                )
            },
    {
        let ghost taken_in = located;
        let ghost before = *self;
        let ghost sent = items_sent(self.history@);
        let LocatedBatch { location, batch } = located;
        let Location { request, first_row, .. } = location;
        let row_group = request.index();
        // The filtered column is requested of all rows.
        let requested_count = request.num_rows() as u32;
        proof {
            self.accepted_rows_can_arrive(taken_in, info_of_batch(self.query, taken_in));
            self.nothing_was_requested_for(row_group);
            assert(batch.column_types() =~= seq![Type::Int64]);
        }
        let passed = self.consume_filtered_column(
            row_group,
            first_row,
            requested_count,
            batch,
            Ghost(sent),
        )?;
        let ghost waiting = *self;
        self.history = Ghost(before.history@.push(Taken { item: taken_in, sent: to_seq(passed) }));
        proof {
            Self::is_right_after_batch(before, waiting, *self, taken_in, passed);
        }
        Ok(passed)
    }

    fn handle_other_columns(&mut self, located: LocatedBatch) -> (result: Result<
        Option<RecordBatch>,
        UnaryError,
    >)
        requires
            old(self).invariant(),
            located.batch.rows().len() > 0,
            (old(self).definition().accepts)(items_taken(old(self).history()), located),
            located.location.request.request().columns != first_columns(old(self).query),
            old(self).kept@.contains_key(located.location.request.request().row_group as usize),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& final(self).history() == old(self).history().push(
                    Taken { item: located, sent: to_seq(result->Ok_0) },
                )
            },
    {
        let ghost taken_in = located;
        let ghost before = *self;
        let ghost sent = items_sent(self.history@);
        let LocatedBatch { location, batch } = located;
        let Location { request, first_row, .. } = location;
        let row_group = request.index();
        proof {
            self.other_columns_can_arrive(taken_in);
        }
        let joined = self.consume_other_columns(row_group, first_row, batch, Ghost(sent))?;
        let ghost waiting = *self;
        self.history = Ghost(before.history@.push(Taken { item: taken_in, sent: to_seq(Some(joined)) }));
        proof {
            Self::is_right_after_batch(before, waiting, *self, taken_in, Some(joined));
        }
        Ok(Some(joined))
    }

    /// A batch with the other columns of a row group is one that the worker waits for.
    proof fn other_columns_can_arrive(&self, located: LocatedBatch)
        requires
            self.invariant(),
            located.batch.rows().len() > 0,
            (self.definition().accepts)(items_taken(self.history()), located),
            located.location.request.request().columns != first_columns(self.query),
            located.location.request.request().row_group <= usize::MAX,
            self.kept@.contains_key(located.location.request.request().row_group as usize),
        ensures
            ({
                let request = located.location.request.request();
                let info = ReadFor::OtherColumns { row_group: request.row_group as usize };
                let first_row = located.location.first_row as int;
                &&& info == info_of_batch(self.query, located)
                &&& self.now@.can_arrive(info, first_row, located.batch.rows())
                &&& self.now@.request(info) == request
            }),
            located.batch.column_types() == pick_columns(
                self.now@.table.column_types(),
                other_columns(self.query),
            ),
    {
        let info = info_of_batch(self.query, located);
        self.accepted_rows_can_arrive(located, info);
        assert(self.knows(self.now@, info));
        whole_columns_have_their_types(other_columns(self.query), self.now@.table.column_types());
    }

    /// While the filtered column of a row group is pending, no request was sent for its
    /// other columns.
    proof fn nothing_was_requested_for(&self, row_group: usize)
        requires
            self.invariant(),
            self.now@.pending.contains_key(ReadFor::FilteredColumn { row_group }),
        ensures
            self.can_request_other_columns(row_group),
    {
        assert forall|request: Request| #[trigger]
            self.requests.sent().contains(request) implies request.row_group != row_group by {
            assert(!self.now@.pending.contains_key(
                ReadFor::FilteredColumn { row_group: request.row_group as usize },
            ));
        }
    }

    /// Once the filtered column arrived of as many row groups as the worker took, it is
    /// not pending for any.
    proof fn nothing_is_left_to_send(&self)
        requires
            self.invariant(),
            self.arrived_count == select_initial_requests(
                self.requests.plan(),
                self.requests.requests(),
            ).len(),
        ensures
            forall|info: ReadFor| #[trigger]
                self.now@.pending.contains_key(info) ==> info is OtherColumns,
    {
        let (start, now) = (self.start@.pending.dom(), self.now@.pending.dom());
        let arrived = start.difference(now);
        initial_requests_are_taken(self.defined_as(), self.requests.plan());
        vstd::set_lib::lemma_len_subset(arrived, start);
        vstd::set_lib::lemma_subset_equality(arrived, start);
        assert forall|info: ReadFor| #[trigger]
            self.now@.pending.contains_key(info) implies info is OtherColumns by {
            assert(now.contains(info));
            if info is FilteredColumn {
                assert(start.contains(info));
                assert(arrived.contains(info));
            }
        }
    }

    /// Closing `requests` changes nothing else.
    proof fn knows_the_same_once_closed(&self, closed: Self)
        requires
            self.invariant(),
            forall|info: ReadFor| #[trigger]
                self.now@.pending.contains_key(info) ==> info is OtherColumns,
            closed == (FilterColumnsFirst { requests: closed.requests, ..*self }),
            closed.requests.plan() == self.requests.plan(),
            closed.requests.requests() == self.requests.requests(),
            closed.requests.sent() == self.requests.sent(),
        ensures
            closed.invariant(),
            closed.definition() == self.definition(),
    {
        assert forall|info: ReadFor| #[trigger]
            self.now@.pending.contains_key(info) implies closed.knows(self.now@, info) by {
            assert(self.knows(self.now@, info));
        }
    }

    /// Whether both are the same but for their history.
    spec fn differs_only_in_history(&self, other: Self) -> bool {
        &&& self.query == other.query
        &&& self.table == other.table
        &&& self.requests == other.requests
        &&& self.gathered == other.gathered
        &&& self.kept == other.kept
        &&& self.arrived_count == other.arrived_count
        &&& self.start == other.start
        &&& self.now == other.now
    }

    proof fn knows_the_same(&self, other: Self)
        requires
            self.differs_only_in_history(other),
            self.knows_all(self.now@),
        ensures
            other.knows_all(self.now@),
    {
        assert forall|info: ReadFor| #[trigger]
            self.now@.pending.contains_key(info) implies other.knows(self.now@, info) by {
            assert(self.knows(self.now@, info));
        }
    }

    proof fn empty_batch_changes_nothing(before: Self, after: Self, located: LocatedBatch)
        requires
            before.invariant(),
            after.differs_only_in_history(before),
            after.history@ == before.history@.push(Taken { item: located, sent: Seq::empty() }),
            located.batch.rows().len() == 0,
        ensures
            after.invariant(),
    {
        let earlier = items_taken(before.history@);
        let sent = items_sent(before.history@);
        Self::take_in(before.history@, located, Seq::empty());
        assert(sent + Seq::<RecordBatch>::empty() =~= sent);
        assert(earlier.push(located) =~= earlier + seq![located]);
        rows_of_two_located_lists(earlier, seq![located]);
        rows_of_one_batch(located);
        assert(rows_of_batches(earlier.push(located)) =~= rows_of_batches(earlier));
        before.knows_the_same(after);
    }

    /// The operator is right after it took in `located` and returned `passed`: `waiting`
    /// is what it was before the history was continued.
    proof fn is_right_after_batch(
        before: Self,
        waiting: Self,
        after: Self,
        located: LocatedBatch,
        passed: Option<RecordBatch>,
    )
        requires
            before.invariant(),
            (before.definition().accepts)(items_taken(before.history()), located),
            ({
                let info = info_of_batch(before.query, located);
                let first_row = located.location.first_row as int;
                let rows = located.batch.rows();
                &&& before.now@.can_arrive(info, first_row, rows)
                &&& before.now@.request(info) == located.location.request.request()
                &&& info is FilteredColumn ==> !is_second_request(
                    before.query,
                    before.now@.request(info),
                )
                &&& exists|request: Option<WithInfo<ReadFor, QueryRowGroupMetadata>>| #[trigger]
                    waiting.went_on_from(
                        before,
                        before.now@.after_arrival(info, first_row, rows.len()),
                        request,
                    )
            }),
            waiting.is_consistent_with(sent_after(items_sent(before.history@), passed)),
            after.differs_only_in_history(waiting),
            after.history@ == before.history@.push(
                Taken {
                    item: located,
                    sent: to_seq(passed),
                },
            ),
        ensures
            after.invariant(),
    {
        let earlier = items_taken(before.history@);
        let sent = items_sent(before.history@);
        let arrived = rows_of_batches(earlier).to_multiset();
        let info = info_of_batch(before.query, located);
        let first_row = located.location.first_row as int;
        let rows = located.batch.rows();
        let start = before.start@;
        let now = before.now@.after_arrival(info, first_row, rows.len());
        let request = choose|request: Option<WithInfo<ReadFor, QueryRowGroupMetadata>>| #[trigger]
            waiting.went_on_from(before, now, request);
        accepted_rows_are_new(earlier, located, before.requests.requests());
        before.requests_differ(info);
        assert(before.knows(before.now@, info));
        assert forall|other: ReadFor| #[trigger]
            start.pending.contains_key(other) implies other is FilteredColumn by {
            assert(is_initial_request(before.query, start.rows(), other, start.pending[other]));
        }
        link_after_arrival(
            before.defined_as(),
            before.now@,
            before.requests.sent(),
            arrived,
            info,
            first_row,
            rows,
        );
        let all = arrived.add(rows_of_batch(located).to_multiset());
        if let Some(request) = request {
            link_after_request(before.defined_as(), now, before.requests.sent(), all, request);
        }
        let sent_now = after.history@.last().sent;
        Self::take_in(before.history@, located, sent_now);
        assert(sent + sent_now =~= sent_after(sent, passed));
        waiting.knows_the_same(after);
    }

    /// Requests for different things are different.
    proof fn requests_differ(&self, info: ReadFor)
        requires
            self.invariant(),
            self.now@.pending.contains_key(info),
        ensures
            forall|other: ReadFor| #[trigger]
                self.now@.pending.contains_key(other) && other != info ==> self.now@.request(other)
                    != self.now@.request(info),
            forall|other: ReadFor| #[trigger]
                self.start@.pending.contains_key(other) && other != info ==> self.start@.request(
                    other,
                ) != self.now@.request(info),
    {
        let (start, now) = (self.start@, self.now@);
        assert(self.knows(now, info));
        assert(can_be_read(now.request(info)));
        assert forall|other: ReadFor| #[trigger]
            now.pending.contains_key(other) && other != info implies now.request(other)
            != now.request(info) by {
            assert(self.knows(now, other));
            assert(can_be_read(now.request(other)));
            if now.request(other) == now.request(info) {
                first_columns_are_not_the_second(self.query);
            }
        }
        assert forall|other: ReadFor| #[trigger]
            start.pending.contains_key(other) && other != info implies start.request(other)
            != now.request(info) by {
            assert(is_initial_request(self.query, start.rows(), other, start.pending[other]));
            if start.request(other) == now.request(info) {
                first_columns_are_not_the_second(self.query);
            }
        }
    }
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<LocatedBatch, RecordBatch> for FilterColumnsFirst {
    closed spec fn definition(&self) -> OperatorDefinition<LocatedBatch, RecordBatch> {
        self.defined_as().definition()
    }

    closed spec fn invariant(&self) -> bool {
        let arrived = rows_of_batches(items_taken(self.history@)).to_multiset();
        &&& can_start(self.defined_as(), self.requests.plan())
        &&& *self.table == self.start@.table
        &&& self.is_consistent_with(items_sent(self.history@))
        &&& is_linked(self.defined_as(), self.now@, self.requests.sent(), arrived)
    }

    closed spec fn history(&self) -> Seq<Taken<LocatedBatch, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<LocatedBatch, RecordBatch> for FilterColumnsFirst {
    fn consume(
        &mut self,
        located: LocatedBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost sent_before = sender.sent();
        let passed = self.handle_batch(located)?;
        proof {
            let sent_now = to_seq(passed);
            assert(sent_between(sent_before, sent_before + sent_now) =~= sent_now);
            assert(sent_before + sent_now =~= sent_after(sent_before, passed));
        }
        if let Some(batch) = passed {
            sender.send(batch)?;
        }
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
        if self.requests.is_closed() {
            return Ok(WorkStatus::Pending);
        }
        // The operator only sends a request when the filtered column of a row group
        // arrived.
        let has_all = match self.requests.initial_request_count() {
            Some(count) => count == self.arrived_count,
            None => false,
        };
        if has_all {
            let ghost before = *self;
            self.requests.close();
            proof {
                before.nothing_is_left_to_send();
                before.knows_the_same_once_closed(*self);
            }
        }
        Ok(if has_all { WorkStatus::Ran } else { WorkStatus::Pending })
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.all_is_sent_at_the_end();
        }
        Ok(true)
    }
}

/// Creates the operator that filters, on the worker that runs it.
pub struct FilterColumnsFirstFactory {
    pub query: IntegerEquals,
    pub table: Arc<ParquetTable>,
    pub requests: RequestSender,
    pub start: Ghost<TableReads<ReadFor>>,
}

impl FilterColumnsFirstFactory {
    pub open spec fn defined_as(&self) -> FilterColumnsFirstDefinition {
        FilterColumnsFirstDefinition {
            query: self.query,
            start: self.start@,
            requests: self.requests.requests(),
        }
    }
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<LocatedBatch, RecordBatch> for FilterColumnsFirstFactory {
    open spec fn definition(&self) -> OperatorDefinition<LocatedBatch, RecordBatch> {
        self.defined_as().definition()
    }

    open spec fn can_build(&self) -> bool {
        &&& can_start(self.defined_as(), self.requests.plan())
        &&& *self.table == self.start@.table
        &&& self.requests.sent().len() == 0
        &&& !self.requests.closed()
    }
}

impl UnaryFactory<LocatedBatch, RecordBatch> for FilterColumnsFirstFactory {
    type Unary = FilterColumnsFirst;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<FilterColumnsFirst> {
        let FilterColumnsFirstFactory { query, table, requests, start } = self;
        Built::new(FilterColumnsFirst::create(query, table, requests, start))
    }
}

pub proof fn filter_columns_first_is_proved()
    ensures
        is_proved::<LocatedBatch, RecordBatch, FilterColumnsFirst>(),
{
    assert forall|operator: FilterColumnsFirst| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.all_is_sent_at_the_end();
    }
}

} // verus!
