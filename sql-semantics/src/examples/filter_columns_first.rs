//! Reads the filtered column of a row group first, and the other columns only
//! for the rows that pass.
//!
//! 1. Pivot reads the filtered column of every row group. As it arrives, the
//!    operator keeps the values that pass and where they were.
//! 2. When all of it has arrived, the operator asks for the other columns of just
//!    those rows, in one request.
//! 3. When those arrive, it puts the two side by side and sends them on.

use super::filter::{find_passing_positions, passes_when_equal};
use super::integer_equals::IntegerEquals;
use crate::batch::{Batch, has_columns, pick_columns};
use crate::operator::passes_all;
use crate::row_bags::{
    add_all, are_passing_positions, filter_keeps_all, is_ascending, missing_all_rows,
    missing_no_rows, missing_rows, missing_rows_arrive, passing_positions_select_filter,
    put_one_in, rows_at, take_one_out,
};
use crate::value::{Row, Rows, Value};
use crate::verified_operator::{
    OperatorDefinition, Output, PendingRequest, Progress, RequestedRows, RowSelection,
    VerifiedOperator, accepts_table, is_arrival,
};
use std::collections::HashMap;
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::std_specs::hash::hash_map_wf;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    vstd::std_specs::hash::group_hash_axioms,
    vstd::set::group_set_lemmas,
};

pub struct FilterColumnsFirst<B: Batch> {
    definition: IntegerEquals,
    /// What passed so far of the filtered column, by the first read of its row
    /// group. Row groups nothing arrived of are not in it.
    gathered: HashMap<u64, GatheredValues<B>>,
    /// The passing values of the filtered column of a row group, by the request
    /// for the other columns of their rows.
    kept: HashMap<u64, B>,
}

/// The passing values of a row group whose filtered column is still arriving.
struct GatheredValues<B: Batch> {
    /// In the order of the row group. The batches can arrive in another one.
    pieces: Vec<Piece>,
    /// The passing values of each piece.
    values: Vec<B>,
}

/// Where the passing values of one arrived batch are in the row group.
struct Piece {
    first_row: u32,
    /// Where the batch ended.
    end_row: Ghost<int>,
    positions: Vec<u32>,
}

/// The table's columns without the filtered one.
spec fn other_columns(definition: IntegerEquals) -> Seq<usize> {
    Seq::new(
        (definition.column_count - 1) as nat,
        |i: int| if i < definition.column { i as usize } else { (i + 1) as usize },
    )
}

spec fn passes(definition: IntegerEquals) -> spec_fn(Row) -> bool {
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

impl<B: Batch> GatheredValues<B> {
    /// Whether these are the passing values of the rows that are not missing.
    closed spec fn is_right(
        &self,
        definition: IntegerEquals,
        rows: Seq<Row>,
        missing: Set<int>,
    ) -> bool {
        &&& self.pieces.len() == self.values.len()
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
        definition: &IntegerEquals,
        first_row: u32,
        batch: &B,
        table_rows: Ghost<Seq<Row>>,
        before: Ghost<Set<int>>,
        after: Ghost<Set<int>>,
    )
        requires
            old(self).is_right(*definition, table_rows@, before@),
            table_rows@.len() <= u32::MAX,
            batch.rows().len() > 0,
            forall|row: int| 0 <= row < table_rows@.len() ==> definition.accepts(
                #[trigger] table_rows@[row],
            ),
            forall|row: int| #[trigger]
                before@.contains(row) ==> 0 <= row < table_rows@.len(),
            forall|i: int|
                0 <= i < batch.rows().len() ==> {
                    &&& #[trigger] before@.contains(first_row + i)
                    &&& batch.rows()[i] == pick_columns(
                        table_rows@[first_row + i],
                        seq![definition.column],
                    )
                },
            forall|row: int| #[trigger]
                after@.contains(row) <==> before@.contains(row) && !(first_row <= row
                    < first_row + batch.rows().len()),
        ensures
            final(self).is_right(*definition, table_rows@, after@),
    {
        let ghost table_rows = table_rows@;
        let ghost end_row = first_row + batch.rows().len();
        assert(before@.contains(first_row + (batch.rows().len() - 1)));
        let ghost rows = table_rows.subrange(first_row as int, end_row);
        proof {
            assert forall|i: int| 0 <= i < batch.rows().len() implies {
                &&& definition.accepts(#[trigger] rows[i])
                &&& batch.rows()[i] == pick_columns(rows[i], seq![definition.column])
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
        if found.len() == 0 {
            return ;
        }
        let values = batch.select_rows(&found);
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
    }

    /// Adds the passing values of the rows from `first_row` to `end_row`.
    fn add_piece(
        &mut self,
        first_row: u32,
        positions: Vec<u32>,
        values: B,
        end_row: Ghost<int>,
        definition: Ghost<IntegerEquals>,
        rows: Ghost<Seq<Row>>,
        before: Ghost<Set<int>>,
        after: Ghost<Set<int>>,
    )
        requires
            old(self).is_right(definition@, rows@, before@),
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
        B,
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
    {
        let GatheredValues { pieces, values } = self;
        let ghost parts = values@.map_values(|batch: B| batch.rows());
        let mut positions: Vec<u32> = Vec::new();
        let mut index: usize = 0;
        while index < pieces.len()
            invariant
                index <= pieces.len() == values.len(),
                self.is_right(definition@, rows@, Set::empty()),
                pieces == self.pieces,
                values == self.values,
                parts == values@.map_values(|batch: B| batch.rows()),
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
        (positions, B::concat(values))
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

spec fn look_up<V>(map: Map<u64, V>, key: u64) -> Option<V> {
    if map.contains_key(key) { Some(map[key]) } else { None }
}

/// The table rows a request is for, with all their columns.
spec fn requested_rows(table: Seq<Seq<Row>>, pending: PendingRequest) -> Seq<Row> {
    pending.positions.map_values(|position: int| table[pending.row_group][position])
}

/// The output rows that depend on a read: for the filtered column those of the
/// whole row group, as nothing is sent before all of it arrived. For the other
/// columns, those not arrived yet.
spec fn owed_by(
    definition: IntegerEquals,
    table: Seq<Seq<Row>>,
    pending: PendingRequest,
    is_for_other_columns: bool,
) -> Rows {
    let rows = requested_rows(table, pending);
    definition.expected_output(
        if is_for_other_columns {
            missing_rows(rows, pending.missing)
        } else {
            rows.to_multiset()
        },
    )
}

/// Whether the operator has what it needs for a pending read.
spec fn is_known_request<B: Batch>(
    definition: IntegerEquals,
    table: Seq<Seq<Row>>,
    pending: PendingRequest,
    kept: Option<B>,
    gathered: Option<GatheredValues<B>>,
) -> bool {
    let table_rows = table[pending.row_group];
    let requested = requested_rows(table, pending);
    &&& 0 <= pending.row_group < table.len()
    &&& forall|i: int|
        0 <= i < pending.positions.len() ==> 0 <= #[trigger] pending.positions[i]
            < table_rows.len()
    &&& forall|i: int| #[trigger]
        pending.missing.contains(i) ==> 0 <= i < pending.positions.len()
    &&& match kept {
        Some(kept) => {
            &&& gathered is None
            &&& pending.columns == other_columns(definition)
            &&& are_filtered_values(definition, kept.rows(), requested)
            &&& forall|i: int|
                0 <= i < requested.len() ==> passes(definition)(#[trigger] requested[i])
        },
        None => {
            &&& pending.columns == seq![definition.column]
            &&& pending.positions == Seq::new(table_rows.len(), |i: int| i)
            &&& table_rows.len() <= u32::MAX
            &&& match gathered {
                Some(gathered) => gathered.is_right(definition, table_rows, pending.missing),
                None => forall|i: int| 0 <= i < table_rows.len() ==> pending.missing.contains(i),
            }
        },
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

/// Arriving rows are no longer missing, so less is owed.
proof fn arrival_reduces_owed(
    definition: IntegerEquals,
    before: Progress,
    request: u64,
    first_row: int,
    row_count: nat,
)
    requires
        before.requests.contains_key(request),
        forall|i: int|
            0 <= i < row_count ==> #[trigger] before.requests[request].missing.contains(
                first_row + i,
            ),
        forall|i: int| #[trigger]
            before.requests[request].missing.contains(i) ==> 0 <= i
                < before.requests[request].positions.len(),
        0 <= first_row,
        row_count > 0,
    ensures
        ({
            let pending = before.requests[request];
            let missing = before.missing_after_arrival(request, first_row, row_count);
            let arrived = requested_rows(before.table, pending).skip(first_row).take(
                row_count as int,
            );
            &&& owed_by(definition, before.table, pending, true) == owed_by(
                definition,
                before.table,
                PendingRequest { missing, ..pending },
                true,
            ).add(definition.expected_output(arrived.to_multiset()))
            &&& missing.is_empty() ==> owed_by(
                definition,
                before.table,
                PendingRequest { missing, ..pending },
                true,
            ) == Multiset::<Row>::empty()
        }),
{
    let pending = before.requests[request];
    let rows = requested_rows(before.table, pending);
    let arrived = rows.skip(first_row).take(row_count as int);
    let missing = before.missing_after_arrival(request, first_row, row_count);
    assert(pending.missing.contains(first_row + (row_count - 1)));
    assert forall|i: int| first_row <= i < first_row + row_count implies #[trigger]
        pending.missing.contains(i) by {
        assert(pending.missing.contains(first_row + (i - first_row)));
    }
    missing_rows_arrive(rows, pending.missing, missing, first_row, first_row + row_count);
    definition.output_of_parts_adds_up(missing_rows(rows, missing), arrived.to_multiset());
    assert(requested_rows(before.table, PendingRequest { missing, ..pending }) =~= rows);
    if missing.is_empty() {
        missing_no_rows(rows, missing);
        assert(definition.expected_output(Multiset::empty()) =~= Multiset::empty());
    }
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

fn add_to_positions(positions: &Vec<u32>, offset: u32) -> (moved: Vec<u32>)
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

impl<B: Batch> FilterColumnsFirst<B> {
    closed spec fn owed(&self, progress: Progress) -> Map<u64, Rows> {
        Map::new(
            progress.requests.dom(),
            |request: u64|
                owed_by(
                    self.definition,
                    progress.table,
                    progress.requests[request],
                    self.kept@.contains_key(request),
                ),
        )
    }

    closed spec fn knows(&self, progress: Progress, request: u64) -> bool {
        is_known_request(
            self.definition,
            progress.table,
            progress.requests[request],
            look_up(self.kept@, request),
            look_up(self.gathered@, request),
        )
    }

    /// The state between two calls: what was sent, together with what is still
    /// owed, is the right output for the input so far.
    closed spec fn is_consistent_with(&self, progress: Progress) -> bool {
        &&& self.knows_all(progress)
        &&& progress.sent.add(add_all(self.owed(progress))) == self.definition.expected_output(
            progress.input,
        )
    }

    /// Whether the operator has what it needs for every pending read, and nothing
    /// else.
    closed spec fn knows_all(&self, progress: Progress) -> bool {
        &&& hash_map_wf(&self.kept)
        &&& hash_map_wf(&self.gathered)
        &&& forall|request: u64| #[trigger]
            self.kept@.contains_key(request) ==> progress.requests.contains_key(request)
        &&& forall|request: u64| #[trigger]
            self.gathered@.contains_key(request) ==> progress.requests.contains_key(request)
        &&& forall|request: u64| #[trigger]
            progress.requests.contains_key(request) ==> self.knows(progress, request)
    }

    /// Keeps the values that pass. Once the whole column arrived, asks for the
    /// other columns of their rows.
    fn consume_filtered_column<O: Output<B>>(
        &mut self,
        arrived: RequestedRows<B>,
        output: &mut O,
        before: Ghost<Progress>,
    )
        requires
            old(self).is_consistent_with(before@),
            accepts_table(old(self).definition, before@),
            !old(self).kept@.contains_key(arrived.request),
            is_arrival(before@, arrived, old(output).progress()),
        ensures
            final(self).definition == old(self).definition,
            final(self).is_consistent_with(final(output).progress()),
    {
        let RequestedRows { request, row_group, first_row, batch, is_last } = arrived;
        let ghost pending = before@.requests[request];
        let ghost table_rows = before@.table[pending.row_group];
        let ghost after = output.progress();
        let ghost missing = before@.missing_after_arrival(
            request,
            first_row as int,
            batch.rows().len(),
        );
        let ghost owed_before = self.owed(before@);
        proof {
            assert(self.knows(before@, request));
            assert(requested_rows(before@.table, pending) =~= table_rows);
            take_one_out(owed_before, request);
            assert forall|i: int| 0 <= i < batch.rows().len() implies {
                &&& #[trigger] pending.missing.contains(first_row + i)
                &&& batch.rows()[i] == pick_columns(
                    table_rows[first_row + i],
                    seq![self.definition.column],
                )
            } by {
                let row = first_row + i;
                assert(before@.can_arrive(request, first_row as int, batch.rows()));
                assert(pending.missing.contains(row));
                assert(pending.positions[row] == row);
                assert(batch.rows()[i] == pick_columns(
                    before@.table[pending.row_group][pending.positions[row]],
                    pending.columns,
                ));
            }
            assert forall|row: int| 0 <= row < table_rows.len() implies self.definition.accepts(
                #[trigger] table_rows[row],
            ) by {
                assert(self.definition.accepts(before@.table[pending.row_group][row]));
            }
        }
        let mut gathered = match self.gathered.remove(&request) {
            Some(gathered) => gathered,
            None => GatheredValues { pieces: Vec::new(), values: Vec::new() },
        };
        gathered.add_batch(
            &self.definition,
            first_row,
            &batch,
            Ghost(table_rows),
            Ghost(pending.missing),
            Ghost(missing),
        );
        if is_last {
            proof {
                assert(missing =~= Set::empty());
                assert(self.owed(after) =~= owed_before.remove(request));
                assert forall|other: u64| #[trigger]
                    after.requests.contains_key(other) implies self.knows(after, other) by {
                    assert(old(self).knows(before@, other));
                }
            }
            self.request_other_columns(row_group, gathered, output);
        } else {
            self.gathered.insert(request, gathered);
            proof {
                assert(requested_rows(after.table, after.requests[request]) =~= table_rows);
                assert(self.owed(after) =~= owed_before);
                assert(self.knows(after, request));
                assert forall|other: u64| #[trigger]
                    after.requests.contains_key(other) implies self.knows(after, other) by {
                    if other != request {
                        assert(old(self).knows(before@, other));
                    }
                }
            }
        }
    }

    /// Asks for the other columns of the rows that pass, once all passing values
    /// of a row group are gathered. Sends the values if there is no other column.
    fn request_other_columns<O: Output<B>>(
        &mut self,
        row_group: usize,
        gathered: GatheredValues<B>,
        output: &mut O,
    )
        requires
            old(self).knows_all(old(output).progress()),
            accepts_table(old(self).definition, old(output).progress()),
            row_group < old(output).progress().table.len(),
            ({
                let progress = old(output).progress();
                let definition = old(self).definition;
                let rows = progress.table[row_group as int];
                &&& rows.len() <= u32::MAX
                &&& gathered.is_right(definition, rows, Set::empty())
                &&& progress.sent.add(
                    definition.expected_output(rows.to_multiset()).add(
                        add_all(old(self).owed(progress)),
                    ),
                ) == definition.expected_output(progress.input)
            }),
        ensures
            final(self).definition == old(self).definition,
            final(self).is_consistent_with(final(output).progress()),
    {
        let ghost definition = self.definition;
        let ghost before = output.progress();
        let ghost table_rows = before.table[row_group as int];
        let ghost owed_before = self.owed(before);
        if gathered.pieces.len() == 0 {
            proof {
                let nothing = Seq::<u32>::empty();
                assert forall|position: u32|
                    position < table_rows.len() && #[trigger] passes(definition)(
                        table_rows[position as int],
                    ) implies nothing.contains(position) by {
                    assert(is_in_pieces(gathered.pieces@, position));
                }
                passing_rows_are_expected(definition, table_rows, nothing);
                assert(rows_at(table_rows, nothing).to_multiset() =~= Multiset::empty());
                assert(definition.expected_output(table_rows.to_multiset()).add(
                    add_all(owed_before),
                ) =~= add_all(owed_before));
            }
            return ;
        }
        let (positions, kept) = gathered.merge(Ghost(definition), Ghost(table_rows));
        let ghost passing = rows_at(table_rows, positions@);
        proof {
            passing_rows_are_expected(definition, table_rows, positions@);
            assert forall|i: int| 0 <= i < passing.len() implies {
                &&& definition.accepts(#[trigger] passing[i])
                &&& passes(definition)(passing[i])
            } by {
                assert(definition.accepts(before.table[row_group as int][positions[i] as int]));
            }
            assert(definition.accepts(passing[0]));
        }
        if self.definition.column_count == 1 {
            proof {
                assert forall|i: int| 0 <= i < passing.len() implies #[trigger] kept.rows()[i]
                    == passing[i] by {
                    assert(definition.accepts(passing[i]));
                    assert(kept.rows()[i] =~= passing[i]);
                }
                assert(kept.rows() =~= passing);
            }
            output.send(kept);
            proof {
                let now = output.progress();
                assert(self.owed(now) =~= owed_before);
                assert(now.sent.add(add_all(owed_before)) =~= before.sent.add(
                    passing.to_multiset().add(add_all(owed_before)),
                ));
                assert forall|other: u64| #[trigger]
                    now.requests.contains_key(other) implies self.knows(now, other) by {
                    assert(self.knows(before, other));
                }
            }
            return ;
        }
        let columns = list_other_columns(&self.definition);
        proof {
            assert forall|row: int| 0 <= row < table_rows.len() implies has_columns(
                #[trigger] table_rows[row],
                columns@,
            ) by {
                assert(definition.accepts(before.table[row_group as int][row]));
            }
        }
        let selection = RowSelection::Positions(positions);
        let request = output.request(row_group, columns, selection);
        self.kept.insert(request, kept);
        proof {
            broadcast use vstd::set_lib::range_set_properties;

            let now = output.progress();
            let requested = requested_rows(now.table, now.requests[request]);
            assert(requested =~= passing);
            missing_all_rows(requested, now.requests[request].missing);
            assert(self.owed(now) =~= owed_before.insert(request, passing.to_multiset()));
            put_one_in(owed_before, request, passing.to_multiset());
            assert(self.knows(now, request));
            assert forall|other: u64| #[trigger]
                now.requests.contains_key(other) implies self.knows(now, other) by {
                if other != request {
                    assert(old(self).knows(before, other));
                }
            }
        }
    }

    /// Puts the kept values next to the columns that arrived and sends the rows.
    fn consume_other_columns<O: Output<B>>(
        &mut self,
        arrived: RequestedRows<B>,
        output: &mut O,
        before: Ghost<Progress>,
    )
        requires
            old(self).is_consistent_with(before@),
            accepts_table(old(self).definition, before@),
            old(self).kept@.contains_key(arrived.request),
            is_arrival(before@, arrived, old(output).progress()),
        ensures
            final(self).definition == old(self).definition,
            final(self).is_consistent_with(final(output).progress()),
    {
        let RequestedRows { request, first_row, batch, is_last, .. } = arrived;
        let ghost definition = self.definition;
        let ghost pending = before@.requests[request];
        let ghost requested = requested_rows(before@.table, pending);
        let ghost rows = requested.skip(first_row as int).take(batch.rows().len() as int);
        let ghost after = output.progress();
        let ghost owed_before = self.owed(before@);
        let kept = self.kept.get(&request).unwrap();
        let _ = kept.count_rows();
        let row_count = batch.count_rows();
        proof {
            assert(self.knows(before@, request));
            assert(pending.missing.contains(first_row + (batch.rows().len() - 1)));
            arrival_reduces_owed(
                definition,
                before@,
                request,
                first_row as int,
                batch.rows().len(),
            );
            assert forall|i: int| 0 <= i < batch.rows().len() implies {
                &&& #[trigger] rows[i] == requested[first_row + i]
                &&& definition.accepts(rows[i])
                &&& passes(definition)(rows[i])
                &&& kept.rows()[first_row + i] == pick_columns(rows[i], seq![definition.column])
                &&& batch.rows()[i] == pick_columns(rows[i], other_columns(definition))
            } by {
                assert(pending.missing.contains(first_row + i));
                let position = pending.positions[first_row + i];
                assert(definition.accepts(before@.table[pending.row_group][position]));
                assert(passes(definition)(requested[first_row + i]));
            }
        }
        let kept_part = kept.select_rows(&list_positions(first_row, row_count));
        let joined = kept_part.join_columns(&batch);
        let table_order = list_joined_positions(&self.definition);
        proof {
            assert forall|i: int| 0 <= i < joined.rows().len() implies {
                &&& #[trigger] joined.rows()[i] == pick_columns(rows[i], seq![definition.column])
                    + pick_columns(rows[i], other_columns(definition))
                &&& joined.rows()[i].len() == definition.column_count
            } by {
                assert(definition.accepts(rows[i]));
            }
            assert forall|i: int| 0 <= i < joined.rows().len() implies has_columns(
                #[trigger] joined.rows()[i],
                table_order@,
            ) by {}
        }
        let result = joined.select_columns(&table_order);
        proof {
            assert(result.rows() =~= rows) by {
                assert forall|i: int| 0 <= i < rows.len() implies #[trigger] result.rows()[i]
                    == rows[i] by {
                    assert(definition.accepts(rows[i]));
                    assert(joined.rows()[i].len() == definition.column_count);
                    assert(result.rows()[i] =~= rows[i]);
                }
            }
            filter_keeps_all(rows, passes(definition));
        }
        output.send(result);
        if is_last {
            self.kept.remove(&request);
        }
        proof {
            let now = output.progress();
            let owed_now = self.owed(now);
            take_one_out(owed_before, request);
            assert(owed_now.remove(request) =~= owed_before.remove(request));
            if is_last {
                assert(owed_now =~= owed_now.remove(request));
            } else {
                take_one_out(owed_now, request);
            }
            assert(now.sent.add(add_all(owed_now)) =~= before@.sent.add(add_all(owed_before)));
            assert forall|other: u64| #[trigger]
                now.requests.contains_key(other) implies self.knows(now, other) by {
                assert(old(self).knows(before@, other));
                if other == request {
                    assert(requested_rows(now.table, now.requests[request]) =~= requested);
                }
            }
        }
    }
}

impl<B: Batch, O: Output<B>> VerifiedOperator<IntegerEquals, B, O> for FilterColumnsFirst<B> {
    closed spec fn definition(&self) -> IntegerEquals {
        self.definition
    }

    closed spec fn invariant(&self, progress: Progress) -> bool {
        self.is_consistent_with(progress)
    }

    open spec fn columns_read_first(definition: IntegerEquals) -> Option<Seq<usize>> {
        Some(seq![definition.column])
    }

    fn list_columns_read_first(definition: &IntegerEquals) -> Option<Vec<usize>> {
        let mut columns: Vec<usize> = Vec::new();
        columns.push(definition.column);
        assert(columns@ =~= seq![definition.column]);
        Some(columns)
    }

    fn create(definition: IntegerEquals) -> Self {
        let operator = FilterColumnsFirst {
            definition,
            gathered: HashMap::new(),
            kept: HashMap::new(),
        };
        proof {
            assert forall|table: Seq<Seq<Row>>|
                operator.is_consistent_with(#[trigger] Progress::start(table)) by {
                let start = Progress::start(table);
                assert(start.sent.add(add_all(operator.owed(start)))
                    =~= definition.expected_output(start.input));
            }
        }
        operator
    }

    fn consume(&mut self, batch: B, output: &mut O, before: Ghost<Progress>) {
        // Pivot reads its rows, so no operator below sends any.
        assert(false);
    }

    /// The row group is part of the input from here on, and all of its output is
    /// owed.
    proof fn first_read_starts(
        &self,
        before: Progress,
        request: u64,
        row_group: int,
        columns: Seq<usize>,
    ) {
        broadcast use vstd::set_lib::range_set_properties;

        let definition = self.definition;
        let rows = before.table[row_group];
        let after = before.after_first_read_started(request, row_group, columns);
        let bag = definition.expected_output(rows.to_multiset());
        assert(requested_rows(after.table, after.requests[request]) =~= rows);
        assert(self.owed(after) =~= self.owed(before).insert(request, bag));
        put_one_in(self.owed(before), request, bag);
        definition.output_of_parts_adds_up(before.input, rows.to_multiset());
        assert(after.sent.add(add_all(self.owed(after))) =~= definition.expected_output(
            after.input,
        ));
        assert(self.knows(after, request));
        assert forall|other: u64| #[trigger]
            after.requests.contains_key(other) implies self.knows(after, other) by {
            if other != request {
                assert(self.knows(before, other));
            }
        }
    }

    fn consume_requested(
        &mut self,
        arrived: RequestedRows<B>,
        output: &mut O,
        before: Ghost<Progress>,
    ) {
        if self.kept.contains_key(&arrived.request) {
            self.consume_other_columns(arrived, output, before);
        } else {
            self.consume_filtered_column(arrived, output, before);
        }
    }

    fn finish(&mut self, output: &mut O) {
        proof {
            let progress = output.progress();
            assert(self.owed(progress).dom() =~= progress.requests.dom());
            assert(progress.sent =~= self.definition.expected_output(progress.input));
        }
    }
}

} // verus!
