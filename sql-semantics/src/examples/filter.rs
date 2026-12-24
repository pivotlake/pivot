//! Filters the rows it is given. It never asks pivot to read anything.

use super::integer_equals::IntegerEquals;
use crate::batch::Batch;
use crate::expression::{Expression, evaluate};
use crate::operator::passes_all;
use crate::row_bags::{add_passing_position, are_passing_positions, rows_at};
use crate::value::{Row, Value};
use crate::verified_operator::{
    OperatorDefinition, Output, Progress, RequestedRows, VerifiedOperator,
};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The definition's condition is true exactly when the column holds the
/// constant.
pub proof fn passes_when_equal(definition: IntegerEquals, row: Row)
    requires
        definition.accepts(row),
    ensures
        passes_all(definition.conditions(), row) <==> row[definition.column as int]
            == Value::Integer(definition.constant as int),
{
    let column = Expression::Column(definition.column as int);
    let constant = Expression::Constant(Value::Integer(definition.constant as int));
    assert(evaluate(column, row) == row[definition.column as int]);
    assert(evaluate(constant, row) == Value::Integer(definition.constant as int));
    assert(evaluate(definition.conditions()[0], row) == Value::Boolean(true)
        <==> row[definition.column as int] == Value::Integer(definition.constant as int));
}

/// The positions of the batch's rows that pass, where `column` of the batch holds
/// the filtered column of `rows`.
pub fn find_passing_positions<B: Batch>(
    definition: &IntegerEquals,
    batch: &B,
    column: usize,
    rows: Ghost<Seq<Row>>,
) -> (positions: Vec<u32>)
    requires
        batch.rows().len() == rows@.len(),
        forall|i: int|
            0 <= i < rows@.len() ==> {
                &&& definition.accepts(#[trigger] rows@[i])
                &&& column < batch.rows()[i].len()
                &&& batch.rows()[i][column as int] == rows@[i][definition.column as int]
            },
    ensures
        are_passing_positions(
            positions@,
            rows@,
            |row: Row| passes_all(definition.conditions(), row),
            rows@.len() as int,
        ),
{
    let ghost rows = rows@;
    let ghost passes = |row: Row| passes_all(definition.conditions(), row);
    let row_count = batch.count_rows();
    let mut positions: Vec<u32> = Vec::new();
    let mut row: u32 = 0;
    assert(rows.take(0).to_multiset().filter(passes) =~= Multiset::empty());
    assert(rows_at(rows, positions@).to_multiset() =~= Multiset::empty());
    while row < row_count
        invariant
            row <= row_count == rows.len(),
            batch.rows().len() == rows.len(),
            forall|i: int|
                0 <= i < rows.len() ==> {
                    &&& definition.accepts(#[trigger] rows[i])
                    &&& column < batch.rows()[i].len()
                    &&& batch.rows()[i][column as int] == rows[i][definition.column as int]
                },
            passes == (|row: Row| passes_all(definition.conditions(), row)),
            are_passing_positions(positions@, rows, passes, row as int),
        decreases row_count - row,
    {
        proof {
            assert(definition.accepts(rows[row as int]));
            add_passing_position(positions@, rows, passes, row);
            passes_when_equal(*definition, rows[row as int]);
        }
        if let Some(integer) = batch.read_integer(column, row) {
            if integer == definition.constant {
                positions.push(row);
            }
        }
        row += 1;
    }
    positions
}

pub struct Filter {
    definition: IntegerEquals,
}

impl<B: Batch, O: Output<B>> VerifiedOperator<IntegerEquals, B, O> for Filter {
    closed spec fn definition(&self) -> IntegerEquals {
        self.definition
    }

    closed spec fn invariant(&self, progress: Progress) -> bool {
        &&& progress.sent == self.definition.expected_output(progress.input)
        &&& progress.requests == Map::<u64, _>::empty()
    }

    fn create(definition: IntegerEquals) -> Self {
        assert(definition.expected_output(Multiset::empty()) =~= Multiset::empty());
        Filter { definition }
    }

    fn consume(&mut self, batch: B, output: &mut O, before: Ghost<Progress>) {
        let ghost rows = batch.rows();
        let positions = find_passing_positions(
            &self.definition,
            &batch,
            self.definition.column,
            Ghost(rows),
        );
        let selected = batch.select_rows(&positions);
        proof {
            assert(rows.take(rows.len() as int) == rows);
            assert(selected.rows() == rows_at(rows, positions@));
            self.definition.output_of_parts_adds_up(before@.input, rows.to_multiset());
        }
        output.send(selected);
    }

    fn consume_requested(
        &mut self,
        arrived: RequestedRows<B>,
        output: &mut O,
        before: Ghost<Progress>,
    ) {
        // It never asks for rows, so none can arrive.
        assert(false);
    }

    fn run(&mut self, output: &mut O) -> bool {
        false
    }

    fn finish(&mut self, output: &mut O) {
    }
}

} // verus!
