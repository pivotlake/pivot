//! Reads the filtered column of a row group first, and the other columns only
//! for the rows that pass.
//!
//! 1. The query requests the filtered column of every row group. As it arrives,
//!    the operator keeps the values that pass and where they were.
//! 2. When all of it has arrived, the operator requests the other columns of just
//!    those rows.
//! 3. When those arrive, it puts the two side by side and sends them on.

use super::integer_equals::IntegerEquals;
use super::passing_rows::find_passing_positions;
#[cfg(verus_only)]
use super::passing_rows::passes_when_equal;
use crate::batch::Batch;
#[cfg(verus_only)]
use crate::batch::{has_columns, pick_columns};
#[cfg(verus_only)]
use crate::operator::passes_all;
#[cfg(verus_only)]
use crate::row_bags::{
    add_all, are_passing_positions, filter_keeps_all, is_ascending, missing_all_rows,
    missing_no_rows, missing_rows, missing_rows_arrive, passing_positions_select_filter,
    put_one_in, rows_at, take_one_out,
};
use crate::step::{Sender, StepError, WithInfo};
#[cfg(verus_only)]
use crate::step::{all_rows, sent_between};
#[cfg(verus_only)]
use crate::table_reads::PendingRead;
use crate::table_reads::{ReadRequest, ReadRows, RowSelection, TableReads};
use crate::value::Row;
#[cfg(verus_only)]
use crate::value::{Rows, Value};
#[cfg(verus_only)]
use crate::verified_operator::Arrivals;
use crate::verified_operator::{OperatorDefinition, VerifiedOperator};
#[cfg(verus_only)]
use crate::verified_query::{QueryDefinition, accepts_table};
use std::collections::HashMap;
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

/// What a request is for. It comes back with every batch of the answer.
pub enum ReadFor {
    FilteredColumn { row_group: usize },
    OtherColumns { row_group: usize },
}

pub struct FilterColumnsFirst<B: Batch> {
    definition: FilterRequested,
    /// What passed so far of the filtered column, by row group. Row groups nothing
    /// arrived of are not in it.
    gathered: HashMap<usize, GatheredValues<B>>,
    /// The passing values of the filtered column, by row group, while the other
    /// columns of their rows are requested.
    kept: HashMap<usize, B>,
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
        if found.is_empty() {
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
        |info: ReadFor| owed_by(query, reads.table, info, reads.pending[info]),
    )
}

/// Whether a request is for the filtered column of a whole row group.
pub open spec fn is_first_request(
    query: IntegerEquals,
    table: Seq<Seq<Row>>,
    info: ReadFor,
    pending: PendingRead,
) -> bool {
    let row_count = table[pending.row_group].len();
    &&& 0 <= pending.row_group < table.len()
    &&& info matches ReadFor::FilteredColumn { row_group } && row_group == pending.row_group
    &&& pending.columns == seq![query.column]
    &&& pending.positions == Seq::new(row_count, |position: int| position)
    &&& pending.missing == Set::range(0, row_count as int)
    &&& row_count <= u32::MAX
}

/// Sends the rows that pass of the row groups whose filtered column was requested
/// for it at the start.
pub struct FilterRequested {
    pub query: IntegerEquals,
}

impl<B: Batch> OperatorDefinition<TableReads<ReadFor>, B> for FilterRequested {
    open spec fn can_start(self, start: TableReads<ReadFor>) -> bool {
        &&& accepts_table(self.query, start.table)
        &&& forall|info: ReadFor| #[trigger]
            start.pending.contains_key(info) ==> is_first_request(
                self.query,
                start.table,
                info,
                start.pending[info],
            )
    }

    open spec fn is_result(self, start: TableReads<ReadFor>, sent: Seq<B>) -> bool {
        all_rows(sent).to_multiset() == add_all(owed(self.query, start))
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
            let arrived = requested_rows(reads.table, pending).skip(first_row).take(
                row_count as int,
            );
            let left = owed_by(
                definition,
                reads.table,
                info,
                PendingRead { missing, ..pending },
            );
            &&& owed_by(definition, reads.table, info, pending) == left.add(
                definition.expected_output(arrived.to_multiset()),
            )
            &&& missing.is_empty() ==> left == Multiset::<Row>::empty()
        }),
{
    let pending = reads.pending[info];
    let rows = requested_rows(reads.table, pending);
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
    assert(requested_rows(reads.table, PendingRead { missing, ..pending }) =~= rows);
    if missing.is_empty() {
        missing_no_rows(rows, missing);
        assert(definition.expected_output(Multiset::empty()) =~= Multiset::empty());
    }
}

/// What sending nothing or one item more does to a list of sent items.
proof fn sent_nothing_or_one<O>(sent: Seq<O>, item: O)
    ensures
        sent_between(sent, sent) == Seq::<O>::empty(),
        sent_between(sent, sent.push(item)) == seq![item],
        sent.is_prefix_of(sent),
        sent.is_prefix_of(sent.push(item)),
{
    assert(sent_between(sent, sent) =~= Seq::<O>::empty());
    assert(sent_between(sent, sent.push(item)) =~= seq![item]);
}

proof fn one_request(reads: TableReads<ReadFor>, request: WithInfo<ReadFor, ReadRequest>)
    ensures
        reads.can_read_all(Seq::empty()),
        reads.after_all_requested(Seq::empty()) == reads,
        reads.can_read_all(seq![request]) == reads.can_read(request),
        reads.after_all_requested(seq![request]) == reads.after_read_requested(request),
{
    let requests = seq![request];
    assert(requests.drop_last() =~= Seq::empty());
    reveal_with_fuel(TableReads::can_read_all, 2);
    reveal_with_fuel(TableReads::after_all_requested, 2);
}

proof fn sent_rows_grow<B: Batch>(sent: Seq<B>, batch: B)
    ensures
        all_rows(sent.push(batch)).to_multiset() == all_rows(sent).to_multiset().add(
            batch.rows().to_multiset(),
        ),
{
    let rows = |batches: Seq<B>| batches.map_values(|batch: B| batch.rows());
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

impl<B: Batch> FilterColumnsFirst<B> {
    /// Whether the operator has what it needs for a pending request.
    closed spec fn knows(&self, reads: TableReads<ReadFor>, info: ReadFor) -> bool {
        let query = self.definition.query;
        let pending = reads.pending[info];
        let table_rows = reads.table[pending.row_group];
        let requested = requested_rows(reads.table, pending);
        &&& 0 <= pending.row_group < reads.table.len()
        &&& forall|i: int|
            0 <= i < pending.positions.len() ==> 0 <= #[trigger] pending.positions[i]
                < table_rows.len()
        &&& forall|i: int| #[trigger]
            pending.missing.contains(i) ==> 0 <= i < pending.positions.len()
        &&& match info {
            ReadFor::FilteredColumn { row_group } => {
                &&& row_group == pending.row_group
                &&& !reads.pending.contains_key(ReadFor::OtherColumns { row_group })
                &&& pending.columns == seq![query.column]
                &&& pending.positions == Seq::new(table_rows.len(), |i: int| i)
                &&& table_rows.len() <= u32::MAX
                &&& match look_up(self.gathered@, row_group) {
                    Some(gathered) => gathered.is_right(query, table_rows, pending.missing),
                    None => forall|i: int|
                        0 <= i < table_rows.len() ==> pending.missing.contains(i),
                }
            },
            ReadFor::OtherColumns { row_group } => {
                &&& row_group == pending.row_group
                &&& pending.columns == other_columns(query)
                &&& self.kept@.contains_key(row_group)
                &&& are_filtered_values(query, self.kept@[row_group].rows(), requested)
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
        &&& accepts_table(self.definition.query, reads.table)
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

    /// The state between two calls: what was sent, together with what is still
    /// owed, is all that was owed at the start.
    closed spec fn is_consistent_with(
        &self,
        start: TableReads<ReadFor>,
        now: TableReads<ReadFor>,
        sent: Seq<B>,
    ) -> bool {
        let query = self.definition.query;
        &&& self.knows_all(now)
        &&& all_rows(sent).to_multiset().add(add_all(owed(query, now))) == add_all(
            owed(query, start),
        )
    }

    /// Whether the operator is consistent after it sent something when `arrived`
    /// was what could still reach it.
    closed spec fn is_consistent_after(
        &self,
        start: TableReads<ReadFor>,
        arrived: TableReads<ReadFor>,
        requests: Seq<WithInfo<ReadFor, ReadRequest>>,
        sent: Seq<B>,
    ) -> bool {
        &&& arrived.can_read_all(requests)
        &&& self.is_consistent_with(start, arrived.after_all_requested(requests), sent)
    }

    /// Keeps the values that pass. Once the whole column arrived, requests the
    /// other columns of their rows.
    fn consume_filtered_column<I: Sender<WithInfo<ReadFor, ReadRequest>>, S: Sender<B>>(
        &mut self,
        row_group: usize,
        read: ReadRows<B>,
        injector: &mut I,
        sender: &mut S,
        start: Ghost<TableReads<ReadFor>>,
        before: Ghost<TableReads<ReadFor>>,
    ) -> (result: Result<(), StepError>)
        requires
            old(self).is_consistent_with(start@, before@, old(sender).sent()),
            before@.can_arrive(
                WithInfo { info: ReadFor::FilteredColumn { row_group }, item: read },
            ),
        ensures
            result is Ok ==> {
                &&& final(self).definition == old(self).definition
                &&& final(injector).identity() == old(injector).identity()
                &&& final(sender).identity() == old(sender).identity()
                &&& old(injector).sent().is_prefix_of(final(injector).sent())
                &&& old(sender).sent().is_prefix_of(final(sender).sent())
                &&& final(self).is_consistent_after(
                    start@,
                    before@.after_arrival(
                        WithInfo { info: ReadFor::FilteredColumn { row_group }, item: read },
                    ),
                    sent_between(old(injector).sent(), final(injector).sent()),
                    final(sender).sent(),
                )
            },
    {
        let ghost info = ReadFor::FilteredColumn { row_group };
        let ghost arrived = before@.after_arrival(WithInfo { info, item: read });
        let ReadRows { first_row, is_last, batch } = read;
        let ghost query = self.definition.query;
        let ghost pending = before@.pending[info];
        let ghost table_rows = before@.table[row_group as int];
        let ghost missing = before@.missing_after(info, first_row as int, batch.rows().len());
        let ghost owed_before = owed(query, before@);
        proof {
            assert(self.knows(before@, info));
            assert(requested_rows(before@.table, pending) =~= table_rows);
            take_one_out(owed_before, info);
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
                assert(batch.rows()[i] == pick_columns(
                    before@.table[pending.row_group][pending.positions[row]],
                    pending.columns,
                ));
            }
            assert forall|row: int| 0 <= row < table_rows.len() implies query.accepts(
                #[trigger] table_rows[row],
            ) by {
                assert(query.accepts(before@.table[pending.row_group][row]));
            }
        }
        let mut gathered = match self.gathered.remove(&row_group) {
            Some(gathered) => gathered,
            None => GatheredValues { pieces: Vec::new(), values: Vec::new() },
        };
        gathered.add_batch(
            &self.definition.query,
            first_row,
            &batch,
            Ghost(table_rows),
            Ghost(pending.missing),
            Ghost(missing),
        );
        if is_last {
            proof {
                assert(missing =~= Set::empty());
                assert(owed(query, arrived) =~= owed_before.remove(info));
                assert forall|other: ReadFor| #[trigger]
                    arrived.pending.contains_key(other) implies self.knows(arrived, other) by {
                    assert(old(self).knows(before@, other));
                }
            }
            self.request_other_columns(
                row_group,
                gathered,
                injector,
                sender,
                start,
                Ghost(arrived),
            )?;
        } else {
            self.gathered.insert(row_group, gathered);
            proof {
                assert(requested_rows(arrived.table, arrived.pending[info]) =~= table_rows);
                assert(owed(query, arrived) =~= owed_before);
                assert(self.knows(arrived, info));
                assert forall|other: ReadFor| #[trigger]
                    arrived.pending.contains_key(other) implies self.knows(arrived, other) by {
                    if other != info {
                        assert(old(self).knows(before@, other));
                    }
                }
                sent_nothing_or_one(injector.sent(), arbitrary());
                sent_nothing_or_one(sender.sent(), arbitrary());
                one_request(arrived, arbitrary());
            }
        }
        Ok(())
    }

    /// Requests the other columns of the rows that pass, once all passing values of
    /// a row group are gathered. Sends the values if there is no other column.
    fn request_other_columns<I: Sender<WithInfo<ReadFor, ReadRequest>>, S: Sender<B>>(
        &mut self,
        row_group: usize,
        gathered: GatheredValues<B>,
        injector: &mut I,
        sender: &mut S,
        start: Ghost<TableReads<ReadFor>>,
        now: Ghost<TableReads<ReadFor>>,
    ) -> (result: Result<(), StepError>)
        requires
            old(self).knows_all(now@),
            row_group < now@.table.len(),
            !now@.pending.contains_key(ReadFor::FilteredColumn { row_group }),
            !now@.pending.contains_key(ReadFor::OtherColumns { row_group }),
            ({
                let query = old(self).definition.query;
                let rows = now@.table[row_group as int];
                &&& rows.len() <= u32::MAX
                &&& gathered.is_right(query, rows, Set::empty())
                &&& all_rows(old(sender).sent()).to_multiset().add(
                    query.expected_output(rows.to_multiset()).add(add_all(owed(query, now@))),
                ) == add_all(owed(query, start@))
            }),
        ensures
            result is Ok ==> {
                &&& final(self).definition == old(self).definition
                &&& final(injector).identity() == old(injector).identity()
                &&& final(sender).identity() == old(sender).identity()
                &&& old(injector).sent().is_prefix_of(final(injector).sent())
                &&& old(sender).sent().is_prefix_of(final(sender).sent())
                &&& final(self).is_consistent_after(
                    start@,
                    now@,
                    sent_between(old(injector).sent(), final(injector).sent()),
                    final(sender).sent(),
                )
            },
    {
        let ghost query = self.definition.query;
        let ghost now = now@;
        let ghost table_rows = now.table[row_group as int];
        let ghost owed_now = owed(query, now);
        proof {
            sent_nothing_or_one(injector.sent(), arbitrary());
            sent_nothing_or_one(sender.sent(), arbitrary());
            one_request(now, arbitrary());
        }
        if gathered.pieces.is_empty() {
            proof {
                let nothing = Seq::<u32>::empty();
                assert forall|position: u32|
                    position < table_rows.len() && #[trigger] passes(query)(
                        table_rows[position as int],
                    ) implies nothing.contains(position) by {
                    assert(is_in_pieces(gathered.pieces@, position));
                }
                passing_rows_are_expected(query, table_rows, nothing);
                assert(rows_at(table_rows, nothing).to_multiset() =~= Multiset::empty());
                assert(query.expected_output(table_rows.to_multiset()).add(add_all(owed_now))
                    =~= add_all(owed_now));
            }
            return Ok(());
        }
        let (positions, kept) = gathered.merge(Ghost(query), Ghost(table_rows));
        let ghost passing = rows_at(table_rows, positions@);
        proof {
            passing_rows_are_expected(query, table_rows, positions@);
            assert forall|i: int| 0 <= i < passing.len() implies {
                &&& query.accepts(#[trigger] passing[i])
                &&& passes(query)(passing[i])
            } by {
                assert(query.accepts(now.table[row_group as int][positions[i] as int]));
            }
            assert(query.accepts(passing[0]));
        }
        if self.definition.query.column_count == 1 {
            proof {
                assert forall|i: int| 0 <= i < passing.len() implies #[trigger] kept.rows()[i]
                    == passing[i] by {
                    assert(query.accepts(passing[i]));
                    assert(kept.rows()[i] =~= passing[i]);
                }
                assert(kept.rows() =~= passing);
                sent_rows_grow(sender.sent(), kept);
                sent_nothing_or_one(sender.sent(), kept);
                let sent = all_rows(sender.sent()).to_multiset();
                assert(sent.add(passing.to_multiset()).add(add_all(owed_now)) =~= sent.add(
                    passing.to_multiset().add(add_all(owed_now)),
                ));
            }
            sender.send(kept)?;
            return Ok(());
        }
        let columns = list_other_columns(&self.definition.query);
        proof {
            assert forall|row: int| 0 <= row < table_rows.len() implies has_columns(
                #[trigger] table_rows[row],
                columns@,
            ) by {
                assert(query.accepts(now.table[row_group as int][row]));
            }
        }
        let request = WithInfo {
            info: ReadFor::OtherColumns { row_group },
            item: ReadRequest { row_group, columns, selection: RowSelection::Positions(positions) },
        };
        let ghost info = request.info;
        let ghost requested = now.after_read_requested(request);
        proof {
            sent_nothing_or_one(injector.sent(), request);
            one_request(now, request);
            assert(now.can_read(request));
        }
        injector.send(request)?;
        self.kept.insert(row_group, kept);
        proof {
            broadcast use vstd::set_lib::range_set_properties;

            let rows = requested_rows(requested.table, requested.pending[info]);
            assert(rows =~= passing);
            missing_all_rows(rows, requested.pending[info].missing);
            assert(owed(query, requested) =~= owed_now.insert(info, passing.to_multiset()));
            put_one_in(owed_now, info, passing.to_multiset());
            assert(self.knows(requested, info));
            assert forall|other: ReadFor| #[trigger]
                requested.pending.contains_key(other) implies self.knows(requested, other) by {
                if other != info {
                    assert(old(self).knows(now, other));
                }
            }
        }
        Ok(())
    }

    /// Puts the kept values next to the columns that arrived and sends the rows.
    fn consume_other_columns<S: Sender<B>>(
        &mut self,
        row_group: usize,
        read: ReadRows<B>,
        sender: &mut S,
        start: Ghost<TableReads<ReadFor>>,
        before: Ghost<TableReads<ReadFor>>,
    ) -> (result: Result<(), StepError>)
        requires
            old(self).is_consistent_with(start@, before@, old(sender).sent()),
            before@.can_arrive(WithInfo { info: ReadFor::OtherColumns { row_group }, item: read }),
        ensures
            result is Ok ==> {
                &&& final(self).definition == old(self).definition
                &&& final(sender).identity() == old(sender).identity()
                &&& old(sender).sent().is_prefix_of(final(sender).sent())
                &&& final(self).is_consistent_with(
                    start@,
                    before@.after_arrival(
                        WithInfo { info: ReadFor::OtherColumns { row_group }, item: read },
                    ),
                    final(sender).sent(),
                )
            },
    {
        let ghost info = ReadFor::OtherColumns { row_group };
        let ghost arrived = before@.after_arrival(WithInfo { info, item: read });
        let ReadRows { first_row, is_last, batch } = read;
        let ghost definition = self.definition.query;
        let ghost pending = before@.pending[info];
        let ghost requested = requested_rows(before@.table, pending);
        let ghost rows = requested.skip(first_row as int).take(batch.rows().len() as int);
        let ghost owed_before = owed(definition, before@);
        assert(self.knows(before@, info));
        let kept = self.kept.get(&row_group).unwrap();
        let _ = kept.count_rows();
        let row_count = batch.count_rows();
        proof {
            assert(pending.missing.contains(first_row + (batch.rows().len() - 1)));
            arrival_reduces_owed(
                definition,
                before@,
                info,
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
        let table_order = list_joined_positions(&self.definition.query);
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
        proof {
            sent_rows_grow(sender.sent(), result);
            sent_nothing_or_one(sender.sent(), result);
        }
        sender.send(result)?;
        if is_last {
            self.kept.remove(&row_group);
        }
        proof {
            let owed_now = owed(definition, arrived);
            take_one_out(owed_before, info);
            assert(owed_now.remove(info) =~= owed_before.remove(info));
            if is_last {
                assert(owed_now =~= owed_now.remove(info));
            } else {
                take_one_out(owed_now, info);
            }
            assert(all_rows(sender.sent()).to_multiset().add(add_all(owed_now)) =~= all_rows(
                old(sender).sent(),
            ).to_multiset().add(add_all(owed_before)));
            assert forall|other: ReadFor| #[trigger]
                arrived.pending.contains_key(other) implies self.knows(arrived, other) by {
                assert(old(self).knows(before@, other));
                if other == info {
                    assert(requested_rows(arrived.table, arrived.pending[info]) =~= requested);
                }
            }
        }
        Ok(())
    }
}

impl<B: Batch> VerifiedOperator<
    WithInfo<ReadFor, ReadRequest>,
    WithInfo<ReadFor, ReadRows<B>>,
    B,
    TableReads<ReadFor>,
    FilterRequested,
> for FilterColumnsFirst<B> {
    closed spec fn definition(&self) -> FilterRequested {
        self.definition
    }

    closed spec fn invariant(
        &self,
        start: TableReads<ReadFor>,
        now: TableReads<ReadFor>,
        sent: Seq<B>,
    ) -> bool {
        self.is_consistent_with(start, now, sent)
    }

    fn create(definition: FilterRequested) -> Self {
        let operator = FilterColumnsFirst {
            definition,
            gathered: HashMap::new(),
            kept: HashMap::new(),
        };
        proof {
            broadcast use vstd::set_lib::range_set_properties;

            assert forall|start: TableReads<ReadFor>| #[trigger]
                OperatorDefinition::<TableReads<ReadFor>, B>::can_start(
                    definition,
                    start,
                ) implies operator.is_consistent_with(start, start, Seq::empty()) by {
                assert forall|info: ReadFor| #[trigger]
                    start.pending.contains_key(info) implies operator.knows(start, info) by {
                    assert(is_first_request(
                        definition.query,
                        start.table,
                        info,
                        start.pending[info],
                    ));
                }
                assert(all_rows(Seq::<B>::empty()) =~= Seq::empty());
                assert(all_rows(Seq::<B>::empty()).to_multiset().add(
                    add_all(owed(definition.query, start)),
                ) =~= add_all(owed(definition.query, start)));
            }
        }
        operator
    }

    fn consume<I: Sender<WithInfo<ReadFor, ReadRequest>>, S: Sender<B>>(
        &mut self,
        item: WithInfo<ReadFor, ReadRows<B>>,
        injector: &mut I,
        sender: &mut S,
        start: Ghost<TableReads<ReadFor>>,
        before: Ghost<TableReads<ReadFor>>,
    ) -> Result<(), StepError> {
        let WithInfo { info, item: read } = item;
        match info {
            ReadFor::FilteredColumn { row_group } => {
                self.consume_filtered_column(row_group, read, injector, sender, start, before)?;
            },
            ReadFor::OtherColumns { row_group } => {
                self.consume_other_columns(row_group, read, sender, start, before)?;
                proof {
                    sent_nothing_or_one(injector.sent(), arbitrary());
                    one_request(before@.after_arrival(item), arbitrary());
                }
            },
        }
        Ok(())
    }

    fn finish<S: Sender<B>>(
        &mut self,
        sender: &mut S,
        start: Ghost<TableReads<ReadFor>>,
        before: Ghost<TableReads<ReadFor>>,
    ) -> Result<(), StepError> {
        proof {
            let owed_now = owed(self.definition.query, before@);
            assert(owed_now.dom() =~= before@.pending.dom());
            assert(all_rows(sender.sent()).to_multiset().add(add_all(owed_now)) =~= all_rows(
                sender.sent(),
            ).to_multiset());
            sent_nothing_or_one(sender.sent(), arbitrary());
        }
        Ok(())
    }
}

} // verus!
