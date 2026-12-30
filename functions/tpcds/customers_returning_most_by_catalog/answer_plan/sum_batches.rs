//! The batches that a worker sends of its sums. A batch has two kinds of rows: the sums of the
//! wanted customers, which have NULL as their count, and the totals of the states, which have
//! NULL as their customer.

use super::plan_parts::{only_first, sum_and_count};
use super::range_sums::{CustomerSum, STATE_COUNT, StateTotal};
use super::returned_rows::{NO_STATE, amount_value, customer_value, state_value};
use super::worker_sums::{WorkerSums, kept_row, kept_rows, total_row, total_rows};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{Sender, UnaryError, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::operator::{SenderSpec, create_error};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The types of what is sent: customer, state, sum and count.
pub open spec fn sent_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Decimal { precision: 38, scale: 2 }, Type::Int64]
}

/// The columns of a kept sum, and no count.
pub open spec fn without_count() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Constant(Value::Null),
    ]
}

/// No customer, and the columns of a total.
pub open spec fn without_customer() -> Seq<Expression> {
    seq![
        Expression::Constant(Value::Null),
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
    ]
}

/// A row that is sent.
#[derive(Clone, Copy)]
pub struct SentRow {
    /// The number of the customer, or 0.
    pub customer: u64,
    pub state: u16,
    pub has_sum: bool,
    pub sum: i128,
    pub count: Option<i64>,
}

pub open spec fn sent_row(made: SentRow) -> Row {
    seq![
        customer_value(made.customer as int),
        state_value(made.state),
        amount_value(made.has_sum, made.sum as int),
        value_or_null(made.count),
    ]
}

pub open spec fn sent_rows(made: Seq<SentRow>) -> Rows {
    made.map_values(|one: SentRow| sent_row(one)).to_multiset()
}

proof fn one_more_is_made(made: Seq<SentRow>, one: SentRow)
    ensures
        sent_rows(made.push(one)) == sent_rows(made).insert(sent_row(one)),
{
    let row_of = |one: SentRow| sent_row(one);
    assert(made.push(one).map_values(row_of) =~= made.map_values(row_of).push(sent_row(one)));
}

/// The rows of all sums, as they are sent.
fn list_rows(sums: &WorkerSums) -> (made: Vec<SentRow>)
    requires
        sums.totals.len() == STATE_COUNT,
        forall|s: int| 0 <= s < STATE_COUNT ==> (#[trigger] sums.totals[s]).value_count <= i64::MAX,
    ensures
        sent_rows(made@) == project(kept_rows(sums.kept@), without_count()).add(
            project(
                total_rows(sums.totals@, STATE_COUNT as int).to_multiset(),
                without_customer(),
            ),
        ),
{
    let mut made: Vec<SentRow> = Vec::with_capacity(sums.kept.len());
    let ghost row_of = |one: CustomerSum| kept_row(one);
    let ghost nothing = Multiset::<Row>::empty();
    let ghost kept = sums.kept@;
    proof {
        assert(made@.map_values(|one: SentRow| sent_row(one)) =~= Seq::<Row>::empty());
        assert(kept.take(0).map_values(row_of) =~= Seq::<Row>::empty());
        assert(project(nothing, without_count()) =~= nothing);
        assert(kept_rows(kept.take(0)) =~= nothing);
        assert(sent_rows(made@) =~= nothing);
    }
    for i in 0..sums.kept.len()
        invariant
            kept == sums.kept@,
            row_of == (|one: CustomerSum| kept_row(one)),
            sent_rows(made@) == project(kept_rows(kept.take(i as int)), without_count()),
    {
        let one = sums.kept[i];
        let ghost before = made@;
        let made_row = SentRow {
            customer: one.customer,
            state: one.found.state,
            has_sum: one.found.has_sum,
            sum: one.found.sum as i128,
            count: None,
        };
        made.push(made_row);
        proof {
            one_more_is_made(before, made_row);
            assert(kept.take(i + 1).map_values(row_of) =~= kept.take(i as int).map_values(
                row_of,
            ).push(kept_row(one)));
            project_adds_a_row(kept_rows(kept.take(i as int)), without_count(), kept_row(one));
            assert(evaluate_each(without_count(), kept_row(one)) =~= sent_row(made_row));
        }
    }
    let ghost of_kept = project(kept_rows(kept), without_count());
    proof {
        assert(kept.take(kept.len() as int) =~= kept);
        assert(total_rows(sums.totals@, 0).to_multiset() =~= nothing);
        assert(project(nothing, without_customer()) =~= nothing);
        assert(of_kept.add(nothing) =~= of_kept);
    }
    for state in 0..STATE_COUNT
        invariant
            sums.totals.len() == STATE_COUNT,
            forall|s: int|
                0 <= s < STATE_COUNT ==> (#[trigger] sums.totals[s]).value_count <= i64::MAX,
            sent_rows(made@) == of_kept.add(
                project(total_rows(sums.totals@, state as int).to_multiset(), without_customer()),
            ),
    {
        let total = sums.totals[state];
        if total.sum_count > 0 {
            let ghost before = made@;
            let made_row = SentRow {
                customer: 0,
                state: state as u16,
                has_sum: total.value_count > 0,
                sum: total.sum,
                count: Some(total.value_count as i64),
            };
            made.push(made_row);
            proof {
                let row = total_row(state as u16, total);
                let earlier = total_rows(sums.totals@, state as int).to_multiset();
                one_more_is_made(before, made_row);
                project_adds_a_row(earlier, without_customer(), row);
                assert(evaluate_each(without_customer(), row) =~= sent_row(made_row));
                let projected = project(earlier, without_customer());
                assert(of_kept.add(projected).insert(sent_row(made_row)) =~= of_kept.add(
                    projected.insert(sent_row(made_row)),
                ));
            }
        }
    }
    made
}

/// The two letters of the state of each row, or two zeros if it has none.
fn list_letters(made: &Vec<SentRow>, start: usize, end: usize) -> (letters: Vec<u8>)
    requires
        start <= end <= made.len(),
        end - start <= MAX_NEW_ROWS,
    ensures
        letters.len() == 2 * (end - start),
        forall|i: int|
            0 <= i < end - start && (#[trigger] made[start + i]).state != NO_STATE ==> state_value(
                made[start + i].state,
            ) == Value::Text(letters@.subrange(2 * i, 2 * i + 2)),
{
    let mut letters: Vec<u8> = Vec::with_capacity(2 * (end - start));
    for i in 0..end - start
        invariant
            start <= end <= made.len(),
            end - start <= MAX_NEW_ROWS,
            letters.len() == 2 * i,
            forall|j: int|
                0 <= j < i && (#[trigger] made[start + j]).state != NO_STATE ==> state_value(
                    made[start + j].state,
                ) == Value::Text(letters@.subrange(2 * j, 2 * j + 2)),
    {
        let ghost before = letters@;
        let state = made[start + i].state;
        letters.push((state / 256) as u8);
        letters.push((state % 256) as u8);
        proof {
            assert forall|j: int|
                0 <= j < i + 1 && (#[trigger] made[start + j]).state != NO_STATE implies state_value(
                made[start + j].state,
            ) == Value::Text(letters@.subrange(2 * j, 2 * j + 2)) by {
                if j < i {
                    assert(letters@.subrange(2 * j, 2 * j + 2) =~= before.subrange(
                        2 * j,
                        2 * j + 2,
                    ));
                } else {
                    assert(letters@.subrange(2 * j, 2 * j + 2) =~= seq![
                        (state / 256) as u8,
                        (state % 256) as u8,
                    ]);
                }
            }
        }
    }
    letters
}

/// Whether the four columns have the values of one of the rows at place `j`.
spec fn has_columns_of(
    columns: (Seq<Value>, Seq<Value>, Seq<Value>, Seq<Value>),
    j: int,
    one: SentRow,
) -> bool {
    let row = sent_row(one);
    &&& columns.0[j] == row[0]
    &&& columns.1[j] == row[1]
    &&& columns.2[j] == row[2]
    &&& columns.3[j] == row[3]
}

/// A batch with the rows from `start` to `end`.
fn create_batch(made: &Vec<SentRow>, start: usize, end: usize, allocator: &mut SlabAllocator) -> (result:
    Result<RecordBatch, UnaryError>)
    requires
        start <= end <= made.len(),
        end - start <= MAX_NEW_ROWS,
    ensures
        result matches Ok(batch) ==> {
            &&& batch.column_types() == sent_types()
            &&& batch.rows() == made@.subrange(start as int, end as int).map_values(
                |one: SentRow| sent_row(one),
            )
        },
{
    let letters = list_letters(made, start, end);
    let count = end - start;
    let mut customers = ColumnBuilder::<i32>::new(allocator, count);
    let mut states = ColumnBuilder::<&[u8]>::new(allocator, count);
    let mut sums = ColumnBuilder::<Decimal>::with_scale(allocator, count, 2);
    let mut counts = ColumnBuilder::<i64>::new(allocator, count);
    for i in 0..count
        invariant
            count == end - start,
            start <= end <= made.len(),
            count <= MAX_NEW_ROWS,
            letters.len() == 2 * count,
            forall|j: int|
                0 <= j < end - start && (#[trigger] made[start + j]).state != NO_STATE
                    ==> state_value(made[start + j].state) == Value::Text(
                    letters@.subrange(2 * j, 2 * j + 2),
                ),
            customers@.len() == i,
            states@.len() == i,
            sums@.len() == i,
            counts@.len() == i,
            customers.capacity() == count,
            states.capacity() == count,
            sums.capacity() == count,
            counts.capacity() == count,
            customers.column_type() == Type::Int32,
            states.column_type() == Type::Utf8,
            sums.column_type() == (Type::Decimal { precision: 38, scale: 2 }),
            counts.column_type() == Type::Int64,
            forall|j: int|
                0 <= j < i ==> #[trigger] has_columns_of(
                    (customers@, states@, sums@, counts@),
                    j,
                    made@[start + j],
                ),
    {
        let one = made[start + i];
        let ghost earlier = (customers@, states@, sums@, counts@);
        let customer = if one.customer == 0 {
            None
        } else if one.customer > i32::MAX as u64 {
            return Err(create_error("a customer has a key that is too large"));
        } else {
            Some((one.customer - 1) as i32)
        };
        let state = if one.state == NO_STATE {
            None
        } else {
            Some(slice_subrange(letters.as_slice(), 2 * i, 2 * i + 2))
        };
        let sum = if one.has_sum {
            Some(Decimal { digits: one.sum, scale: 2 })
        } else {
            None
        };
        customers.push(allocator, customer)?;
        states.push(allocator, state)?;
        sums.push(allocator, sum)?;
        counts.push(allocator, one.count)?;
        proof {
            let row = sent_row(made[start + i]);
            assert(one == made[start + i]);
            assert(customers@[i as int] == row[0]);
            assert(states@[i as int] == row[1]);
            assert(sums@[i as int] == row[2]);
            assert(counts@[i as int] == row[3]);
            let columns = (customers@, states@, sums@, counts@);
            assert forall|j: int| 0 <= j < i + 1 implies #[trigger] has_columns_of(
                columns,
                j,
                made@[start + j],
            ) by {
                if j < i {
                    assert(has_columns_of(earlier, j, made@[start + j]));
                }
            }
        }
    }
    let ghost written = (customers@, states@, sums@, counts@);
    let columns: Vec<ArrayRef> = vec![
        customers.finish(),
        states.finish(),
        sums.finish(),
        counts.finish(),
    ];
    let batch = RecordBatch::create(columns);
    proof {
        assert(batch.column_types() =~= sent_types());
        let rows = made@.subrange(start as int, end as int).map_values(
            |one: SentRow| sent_row(one),
        );
        assert forall|j: int| 0 <= j < rows.len() implies batch.rows()[j] == rows[j] by {
            assert(has_columns_of(written, j, made@[start + j]));
            assert(batch.rows()[j] =~= rows[j]);
        }
        assert(batch.rows() =~= rows);
    }
    Ok(batch)
}

/// What is sent for the sums of a worker, as rows.
pub open spec fn rows_of_sums(sums: WorkerSums) -> Rows {
    project(kept_rows(sums.kept@), without_count()).add(
        project(total_rows(sums.totals@, STATE_COUNT as int).to_multiset(), without_customer()),
    )
}

/// Whether each batch has the columns that are sent.
pub open spec fn have_sent_types(sent: Seq<RecordBatch>) -> bool {
    forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == sent_types()
}

/// Sends the sums of a worker.
pub fn send_sums(
    sums: &WorkerSums,
    allocator: &mut SlabAllocator,
    sender: &mut dyn Sender<RecordBatch>,
) -> (result: UnaryResult<Ghost<Seq<RecordBatch>>>)
    requires
        sums.totals.len() == STATE_COUNT,
        forall|s: int| 0 <= s < STATE_COUNT ==> (#[trigger] sums.totals[s]).value_count <= i64::MAX,
    ensures
        result matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& have_sent_types(sent@)
            &&& rows_of_items(sent@, rows_in()) == rows_of_sums(*sums)
        },
{
    let made = list_rows(sums);
    let ghost sent_before = sender.sent();
    let ghost mut sent = Seq::<RecordBatch>::empty();
    let ghost row_of = |one: SentRow| sent_row(one);
    let mut start: usize = 0;
    proof {
        assert(sent_before + sent =~= sent_before);
        assert(made@.take(0).map_values(row_of) =~= Seq::<Row>::empty());
        assert(sent_rows(made@.take(0)) =~= Multiset::<Row>::empty());
    }
    while start < made.len()
        invariant
            row_of == (|one: SentRow| sent_row(one)),
            start <= made.len(),
            sender.sent() == sent_before + sent,
            have_sent_types(sent),
            rows_of_items(sent, rows_in()) == sent_rows(made@.take(start as int)),
        decreases made.len() - start,
    {
        let end = if made.len() - start > MAX_NEW_ROWS {
            start + MAX_NEW_ROWS
        } else {
            made.len()
        };
        let batch = create_batch(&made, start, end, allocator)?;
        let ghost sent_batch = batch;
        sender.send(batch)?;
        proof {
            let more = sent.push(sent_batch);
            let (first, second) = (
                made@.take(start as int).map_values(row_of),
                made@.subrange(start as int, end as int).map_values(row_of),
            );
            assert(more.drop_last() =~= sent);
            assert(made@.take(end as int).map_values(row_of) =~= first + second);
            vstd::seq_lib::lemma_multiset_commutative(first, second);
            assert(sent_before + more =~= (sent_before + sent).push(sent_batch));
            assert forall|i: int| 0 <= i < more.len() implies (#[trigger] more[i]).column_types()
                == sent_types() by {
                if i < sent.len() {
                    assert(more[i] == sent[i]);
                }
            }
            sent = more;
        }
        start = end;
    }
    assert(made@.take(made.len() as int) =~= made@);
    Ok(Ghost(sent))
}

} // verus!
