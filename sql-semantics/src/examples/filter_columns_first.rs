//! Reads the filtered column of a row group first, and the other columns only
//! for the rows that pass.
//!
//! 1. `run` claims a row group and asks for the filtered column.
//! 2. When a batch of it arrives, the operator keeps the values that pass and
//!    asks for the other columns of just those rows.
//! 3. When those arrive, it puts the two side by side and sends them on.

use super::filter::{find_passing_positions, passes_when_equal};
use super::integer_equals::IntegerEquals;
use crate::batch::{Batch, has_columns, pick_columns};
use crate::operator::passes_all;
use crate::row_bags::{
    add_all, are_passing_positions, filter_keeps_all, missing_all_rows, missing_no_rows,
    missing_rows, missing_rows_arrive, put_one_in, rows_at, take_one_out,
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
    /// The passing values of the filtered column, by the request for the other
    /// columns of their rows.
    kept: HashMap<u64, B>,
}

/// The table's columns without the filtered one.
spec fn other_columns(definition: IntegerEquals) -> Seq<usize> {
    Seq::new(
        (definition.column_count - 1) as nat,
        |i: int| if i < definition.column { i as usize } else { (i + 1) as usize },
    )
}

/// The table rows a request is for, with all their columns.
spec fn requested_rows(progress: Progress, pending: PendingRequest) -> Seq<Row> {
    pending.positions.map_values(|position: int| progress.table[pending.row_group][position])
}

/// The output rows that depend on a request: of those not arrived yet, the ones
/// that pass.
spec fn owed_by(definition: IntegerEquals, progress: Progress, request: u64) -> Rows {
    let pending = progress.requests[request];
    definition.expected_output(missing_rows(requested_rows(progress, pending), pending.missing))
}

spec fn owed(definition: IntegerEquals, progress: Progress) -> Map<u64, Rows> {
    Map::new(progress.requests.dom(), |request: u64| owed_by(definition, progress, request))
}

/// Whether the operator knows what a pending request is for.
spec fn is_known_request(
    definition: IntegerEquals,
    kept: Map<u64, Seq<Row>>,
    progress: Progress,
    request: u64,
) -> bool {
    let pending = progress.requests[request];
    let table_rows = progress.table[pending.row_group];
    let requested = requested_rows(progress, pending);
    &&& 0 <= pending.row_group < progress.table.len()
    &&& forall|i: int|
        0 <= i < pending.positions.len() ==> 0 <= #[trigger] pending.positions[i]
            < table_rows.len()
    &&& forall|i: int| #[trigger]
        pending.missing.contains(i) ==> 0 <= i < pending.positions.len()
    &&& if kept.contains_key(request) {
        &&& pending.columns == other_columns(definition)
        &&& kept[request].len() == requested.len()
        &&& forall|i: int|
            0 <= i < requested.len() ==> {
                &&& #[trigger] kept[request][i] == pick_columns(
                    requested[i],
                    seq![definition.column],
                )
                &&& passes_all(definition.conditions(), requested[i])
            }
    } else {
        &&& pending.columns == seq![definition.column]
        &&& pending.positions == Seq::new(table_rows.len(), |i: int| i)
        &&& table_rows.len() <= u32::MAX
    }
}

/// The state between two calls: what was sent, together with what is still
/// owed, is the right output for the input so far.
spec fn is_consistent(
    definition: IntegerEquals,
    kept: Map<u64, Seq<Row>>,
    progress: Progress,
) -> bool {
    &&& progress.sent.add(add_all(owed(definition, progress))) == definition.expected_output(
        progress.input,
    )
    &&& forall|request: u64| #[trigger]
        kept.contains_key(request) ==> progress.requests.contains_key(request)
    &&& forall|request: u64| #[trigger]
        progress.requests.contains_key(request) ==> is_known_request(
            definition,
            kept,
            progress,
            request,
        )
}

/// The definition returns exactly the rows at the passing positions.
proof fn passing_rows_are_expected(
    definition: IntegerEquals,
    rows: Seq<Row>,
    positions: Seq<u32>,
)
    requires
        are_passing_positions(
            positions,
            rows,
            |row: Row| passes_all(definition.conditions(), row),
            rows.len() as int,
        ),
    ensures
        definition.expected_output(rows.to_multiset()) == rows_at(rows, positions).to_multiset(),
        definition.expected_output(rows_at(rows, positions).to_multiset()) == rows_at(
            rows,
            positions,
        ).to_multiset(),
        forall|i: int|
            0 <= i < positions.len() ==> passes_all(
                definition.conditions(),
                #[trigger] rows_at(rows, positions)[i],
            ),
{
    let passes = |row: Row| passes_all(definition.conditions(), row);
    let passing = rows_at(rows, positions);
    assert(rows.take(rows.len() as int) == rows);
    assert(passing.to_multiset().filter(passes) =~= passing.to_multiset());
    assert forall|i: int| 0 <= i < positions.len() implies passes(#[trigger] passing[i]) by {
        assert(passing.contains(passing[i]));
        assert(passing.to_multiset().count(passing[i]) > 0);
    }
}

/// Arriving rows are no longer owed.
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
            let arrived = requested_rows(before, before.requests[request]).skip(first_row).take(
                row_count as int,
            );
            let after = before.after_arrival(request, first_row, row_count);
            add_all(owed(definition, before)) == add_all(owed(definition, after)).add(
                definition.expected_output(arrived.to_multiset()),
            )
        }),
{
    let pending = before.requests[request];
    let rows = requested_rows(before, pending);
    let arrived = rows.skip(first_row).take(row_count as int);
    let after = before.after_arrival(request, first_row, row_count);
    let missing = before.missing_after_arrival(request, first_row, row_count);
    let owed_before = owed(definition, before);
    let owed_after = owed(definition, after);
    assert(pending.missing.contains(first_row + (row_count - 1)));
    assert forall|i: int| first_row <= i < first_row + row_count implies #[trigger]
        pending.missing.contains(i) by {
        assert(pending.missing.contains(first_row + (i - first_row)));
    }
    missing_rows_arrive(rows, pending.missing, missing, first_row, first_row + row_count);
    definition.output_of_parts_adds_up(missing_rows(rows, missing), arrived.to_multiset());
    take_one_out(owed_before, request);
    assert(owed_before.remove(request) =~= owed_after.remove(request));
    if missing.is_empty() {
        missing_no_rows(rows, missing);
        assert(definition.expected_output(Multiset::empty()) =~= Multiset::empty());
        assert(owed_after =~= owed_after.remove(request));
    } else {
        take_one_out(owed_after, request);
    }
    assert(add_all(owed_before) =~= add_all(owed_after).add(
        definition.expected_output(arrived.to_multiset()),
    ));
}

/// A pending request stays known when rows of it, or of another request, arrive.
proof fn known_request_stays_known(
    definition: IntegerEquals,
    kept: Map<u64, Seq<Row>>,
    kept_after: Map<u64, Seq<Row>>,
    before: Progress,
    after: Progress,
    request: u64,
)
    requires
        is_known_request(definition, kept, before, request),
        after.table == before.table,
        after.requests[request] == (PendingRequest {
            missing: after.requests[request].missing,
            ..before.requests[request]
        }),
        forall|i: int| #[trigger]
            after.requests[request].missing.contains(i)
                ==> before.requests[request].missing.contains(i),
        kept_after.contains_key(request) == kept.contains_key(request),
        kept.contains_key(request) ==> kept_after[request] == kept[request],
    ensures
        is_known_request(definition, kept_after, after, request),
{
    let pending = before.requests[request];
    assert(requested_rows(after, pending) =~= requested_rows(before, pending));
}

/// Nothing is wrong with the pending requests when only the input and the sent
/// rows changed, and changed by the same output.
proof fn keeps_requests(
    definition: IntegerEquals,
    kept: Map<u64, Seq<Row>>,
    before: Progress,
    after: Progress,
    added: Rows,
)
    requires
        is_consistent(definition, kept, before),
        after.requests == before.requests,
        after.table == before.table,
        after.sent == before.sent.add(added),
        definition.expected_output(after.input) == definition.expected_output(before.input).add(
            added,
        ),
    ensures
        is_consistent(definition, kept, after),
{
    assert(owed(definition, after) =~= owed(definition, before));
    assert(after.sent.add(add_all(owed(definition, after))) =~= definition.expected_output(
        after.input,
    ));
    assert forall|request: u64| #[trigger]
        after.requests.contains_key(request) implies is_known_request(
        definition,
        kept,
        after,
        request,
    ) by {
        known_request_stays_known(definition, kept, kept, before, after, request);
    }
}

/// The rows of a new request are owed.
proof fn request_adds_owed(
    definition: IntegerEquals,
    before: Progress,
    after: Progress,
    request: u64,
)
    requires
        !before.requests.contains_key(request),
        after.requests == before.requests.insert(request, after.requests[request]),
        after.table == before.table,
        after.requests[request].missing == Set::range(
            0,
            after.requests[request].positions.len() as int,
        ),
    ensures
        add_all(owed(definition, after)) == add_all(owed(definition, before)).add(
            definition.expected_output(
                requested_rows(after, after.requests[request]).to_multiset(),
            ),
        ),
{
    broadcast use vstd::set_lib::range_set_properties;

    let rows = requested_rows(after, after.requests[request]);
    missing_all_rows(rows, after.requests[request].missing);
    let bag = definition.expected_output(rows.to_multiset());
    assert(owed(definition, after) =~= owed(definition, before).insert(request, bag));
    put_one_in(owed(definition, before), request, bag);
    assert(add_all(owed(definition, after)) =~= add_all(owed(definition, before)).add(bag));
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
    /// The kept values as rows of one column.
    closed spec fn kept_rows(&self) -> Map<u64, Seq<Row>> {
        Map::new(self.kept@.dom(), |request: u64| self.kept@[request].rows())
    }

    closed spec fn is_consistent_with(&self, progress: Progress) -> bool {
        &&& hash_map_wf(&self.kept)
        &&& is_consistent(self.definition, self.kept_rows(), progress)
    }

    /// Keeps the values that pass, and asks for the other columns of their rows.
    fn consume_filtered_column<O: Output<B>>(
        &mut self,
        arrived: RequestedRows<B>,
        output: &mut O,
        before: Ghost<Progress>,
    )
        requires
            old(self).is_consistent_with(before@),
            accepts_table(old(self).definition, before@),
            !old(self).kept_rows().contains_key(arrived.request),
            is_arrival(before@, arrived, old(output).progress()),
        ensures
            final(self).definition == old(self).definition,
            final(self).is_consistent_with(final(output).progress()),
    {
        let RequestedRows { request, row_group, first_row, batch, .. } = arrived;
        let ghost definition = self.definition;
        let ghost pending = before@.requests[request];
        let ghost requested = requested_rows(before@, pending);
        let ghost rows = requested.skip(first_row as int).take(batch.rows().len() as int);
        let ghost after = output.progress();
        let ghost kept_before = self.kept_rows();
        proof {
            assert(is_known_request(definition, kept_before, before@, request));
            arrival_reduces_owed(
                definition,
                before@,
                request,
                first_row as int,
                batch.rows().len(),
            );
            assert(pending.missing.contains(first_row + (batch.rows().len() - 1)));
            assert forall|i: int| 0 <= i < batch.rows().len() implies {
                &&& first_row + i < requested.len()
                &&& definition.accepts(rows[i])
                &&& #[trigger] rows[i] == before@.table[pending.row_group][first_row + i]
                &&& batch.rows()[i] == pick_columns(rows[i], seq![definition.column])
            } by {
                assert(pending.missing.contains(first_row + i));
                assert(definition.accepts(
                    before@.table[pending.row_group][pending.positions[first_row + i]],
                ));
            }
        }
        let positions = find_passing_positions(&self.definition, &batch, 0, Ghost(rows));
        let ghost passes = |row: Row| passes_all(definition.conditions(), row);
        let ghost passing = rows_at(rows, positions@);
        proof {
            passing_rows_are_expected(definition, rows, positions@);
            assert forall|other: u64| #[trigger]
                after.requests.contains_key(other) implies is_known_request(
                definition,
                kept_before,
                after,
                other,
            ) by {
                known_request_stays_known(
                    definition,
                    kept_before,
                    kept_before,
                    before@,
                    after,
                    other,
                );
            }
        }
        if positions.len() == 0 {
            proof {
                assert(passing.to_multiset() =~= Multiset::empty());
                assert(definition.expected_output(passing.to_multiset()) =~= Multiset::empty());
                assert(after.sent.add(add_all(owed(definition, after))) =~= after.sent.add(
                    add_all(owed(definition, before@)),
                ));
            }
            return ;
        }
        let kept = batch.select_rows(&positions);
        proof {
            assert(definition.accepts(rows[positions[0] as int]));
        }
        if self.definition.column_count == 1 {
            proof {
                assert(kept.rows() =~= passing) by {
                    assert forall|i: int| 0 <= i < passing.len() implies kept.rows()[i]
                        == #[trigger] passing[i] by {
                        assert(definition.accepts(rows[positions[i] as int]));
                        assert(kept.rows()[i] =~= passing[i]);
                    }
                }
            }
            output.send(kept);
            proof {
                passing_rows_are_expected(definition, rows, positions@);
                assert(owed(definition, output.progress()) =~= owed(definition, after));
                assert(output.progress().sent.add(add_all(owed(definition, after)))
                    =~= after.sent.add(add_all(owed(definition, before@))));
                assert forall|other: u64| #[trigger]
                    output.progress().requests.contains_key(other) implies is_known_request(
                    definition,
                    kept_before,
                    output.progress(),
                    other,
                ) by {
                    known_request_stays_known(
                        definition,
                        kept_before,
                        kept_before,
                        after,
                        output.progress(),
                        other,
                    );
                }
            }
            return ;
        }
        let selection = RowSelection::Positions(add_to_positions(&positions, first_row));
        let columns = list_other_columns(&self.definition);
        let request = output.request(row_group, columns, selection);
        self.kept.insert(request, kept);
        proof {
            let now = output.progress();
            assert(self.kept_rows() =~= kept_before.insert(request, kept.rows()));
            assert(requested_rows(now, now.requests[request]) =~= passing);
            request_adds_owed(definition, after, now, request);
            assert(now.sent.add(add_all(owed(definition, now))) =~= after.sent.add(
                add_all(owed(definition, before@)),
            ));
            assert(is_known_request(definition, self.kept_rows(), now, request));
            assert forall|other: u64| #[trigger]
                now.requests.contains_key(other) implies is_known_request(
                definition,
                self.kept_rows(),
                now,
                other,
            ) by {
                if other != request {
                    known_request_stays_known(
                        definition,
                        kept_before,
                        self.kept_rows(),
                        after,
                        now,
                        other,
                    );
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
            old(self).kept_rows().contains_key(arrived.request),
            is_arrival(before@, arrived, old(output).progress()),
        ensures
            final(self).definition == old(self).definition,
            final(self).is_consistent_with(final(output).progress()),
    {
        let RequestedRows { request, first_row, batch, is_last, .. } = arrived;
        let ghost definition = self.definition;
        let ghost pending = before@.requests[request];
        let ghost requested = requested_rows(before@, pending);
        let ghost rows = requested.skip(first_row as int).take(batch.rows().len() as int);
        let ghost after = output.progress();
        let ghost kept_before = self.kept_rows();
        let kept = self.kept.get(&request).unwrap();
        let _ = kept.count_rows();
        let row_count = batch.count_rows();
        proof {
            assert(is_known_request(definition, kept_before, before@, request));
            assert(kept_before[request] == kept.rows());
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
                &&& passes_all(definition.conditions(), rows[i])
                &&& kept.rows()[first_row + i] == pick_columns(rows[i], seq![definition.column])
                &&& batch.rows()[i] == pick_columns(rows[i], other_columns(definition))
            } by {
                assert(pending.missing.contains(first_row + i));
                let position = pending.positions[first_row + i];
                assert(definition.accepts(before@.table[pending.row_group][position]));
                assert(rows[i] == requested[first_row + i]);
                assert(kept_before[request][first_row + i] == kept.rows()[first_row + i]);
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
            filter_keeps_all(rows, |row: Row| passes_all(definition.conditions(), row));
        }
        output.send(result);
        if is_last {
            self.kept.remove(&request);
        }
        proof {
            let now = output.progress();
            assert(owed(definition, now) =~= owed(definition, after));
            assert(now.sent.add(add_all(owed(definition, now))) =~= before@.sent.add(
                add_all(owed(definition, before@)),
            ));
            assert forall|other: u64| #[trigger]
                now.requests.contains_key(other) implies is_known_request(
                definition,
                self.kept_rows(),
                now,
                other,
            ) by {
                known_request_stays_known(
                    definition,
                    kept_before,
                    self.kept_rows(),
                    before@,
                    now,
                    other,
                );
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

    fn create(definition: IntegerEquals) -> Self {
        let operator = FilterColumnsFirst { definition, kept: HashMap::new() };
        proof {
            assert forall|table: Seq<Seq<Row>>| is_consistent(
                definition,
                operator.kept_rows(),
                #[trigger] Progress::start(table),
            ) by {
                let start = Progress::start(table);
                assert(start.sent.add(add_all(owed(definition, start)))
                    =~= definition.expected_output(start.input));
            }
        }
        operator
    }

    /// Its input is the row groups it claims, but rows given to it are filtered
    /// all the same.
    fn consume(&mut self, batch: B, output: &mut O, before: Ghost<Progress>) {
        let ghost definition = self.definition;
        let ghost rows = batch.rows();
        let ghost given = output.progress();
        let positions = find_passing_positions(
            &self.definition,
            &batch,
            self.definition.column,
            Ghost(rows),
        );
        let selected = batch.select_rows(&positions);
        output.send(selected);
        proof {
            let now = output.progress();
            assert(selected.rows() == rows_at(rows, positions@));
            passing_rows_are_expected(definition, rows, positions@);
            definition.output_of_parts_adds_up(before@.input, rows.to_multiset());
            keeps_requests(
                definition,
                self.kept_rows(),
                before@,
                now,
                selected.rows().to_multiset(),
            );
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

    fn run(&mut self, output: &mut O) -> bool {
        let ghost definition = self.definition;
        let ghost before = output.progress();
        let Some(row_group) = output.claim_row_group() else {
            return false;
        };
        let ghost claimed = output.progress();
        let ghost rows = before.table[row_group.index as int];
        proof {
            definition.output_of_parts_adds_up(before.input, rows.to_multiset());
        }
        if row_group.row_count == 0 {
            proof {
                assert(rows.to_multiset() =~= Multiset::empty());
                assert(claimed.input =~= before.input);
                assert(claimed.sent =~= before.sent.add(Multiset::empty()));
                assert(definition.expected_output(before.input)
                    =~= definition.expected_output(before.input).add(Multiset::empty()));
                keeps_requests(
                    definition,
                    self.kept_rows(),
                    before,
                    claimed,
                    Multiset::empty(),
                );
            }
            return true;
        }
        proof {
            assert(definition.accepts(rows[0]));
            assert forall|row: int| 0 <= row < rows.len() implies has_columns(
                #[trigger] rows[row],
                seq![definition.column],
            ) by {
                assert(definition.accepts(before.table[row_group.index as int][row]));
            }
        }
        let mut columns: Vec<usize> = Vec::new();
        columns.push(self.definition.column);
        assert(columns@ =~= seq![definition.column]);
        let request = output.request(row_group.index, columns, RowSelection::All);
        proof {
            let now = output.progress();
            assert(requested_rows(now, now.requests[request]) =~= rows);
            request_adds_owed(definition, claimed, now, request);
            assert(owed(definition, claimed) =~= owed(definition, before));
            assert(now.sent.add(add_all(owed(definition, now))) =~= definition.expected_output(
                now.input,
            ));
            assert(is_known_request(definition, self.kept_rows(), now, request));
            assert forall|other: u64| #[trigger]
                now.requests.contains_key(other) implies is_known_request(
                definition,
                self.kept_rows(),
                now,
                other,
            ) by {
                if other != request {
                    known_request_stays_known(
                        definition,
                        self.kept_rows(),
                        self.kept_rows(),
                        before,
                        now,
                        other,
                    );
                }
            }
        }
        true
    }

    fn finish(&mut self, output: &mut O) {
        proof {
            let progress = output.progress();
            assert(owed(self.definition, progress).dom() =~= progress.requests.dom());
            assert(progress.sent =~= self.definition.expected_output(progress.input));
        }
    }
}

} // verus!
