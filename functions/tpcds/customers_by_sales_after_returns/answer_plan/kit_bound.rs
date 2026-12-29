//! The step that limits how many rows a chain sends, and how far from zero the decimals of some
//! columns are. It changes no row: the query fails if there are more rows, or a decimal with more
//! digits. A step that adds numbers up needs it, to know that its sums have room.

use super::kit_rows::{same_rows_arrive, sends_exactly};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, RecordBatchOperatorSpec, Sender, Unary, UnaryError,
    UnaryFactory, UnaryResult, stealable_fifo,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    each_item_is_in_a_list, received_batches_have_types, rows_in, rows_of_one, rows_of_two_lists,
    rows_of_workers_are_rows_of_batches, taking_in_and_sending_goes_on,
};
use sql_semantics::facts::row_bags::find_item_with_row;
use sql_semantics::pipeline::batch::{Batch, has_columns};
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, value_or_null};
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{
    Chain, definitions_of, have_types, operator_can_send, operators_can_send, sends_types,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnaryFactorySpec, UnarySpec, all_rows, create_error,
    is_proved, items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `chain` never has sent more than `most` rows, finished or not.
pub open spec fn sends_at_most(chain: RecordBatchOperatorSpec, most: nat) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        chain.can_send(sent, is_finished) ==> rows_of_workers(sent).len() <= most
}

/// A decimal that the step checks has fewer digits than this number.
pub const SMALL_DECIMAL_LIMIT: i128 = 1_000_000_000_000_000_000;

/// Whether `value` is no decimal with as many digits as `SMALL_DECIMAL_LIMIT`.
pub open spec fn is_small(value: Value) -> bool {
    value matches Value::Decimal { digits, .. } ==> -SMALL_DECIMAL_LIMIT < digits
        < SMALL_DECIMAL_LIMIT
}

/// Whether the values of `row` in `columns` are small.
pub open spec fn has_small_decimals(row: Row, columns: Seq<usize>) -> bool {
    forall|i: int| 0 <= i < columns.len() ==> is_small(row[#[trigger] columns[i] as int])
}

/// Whether the decimals of `columns` are small in every row that `chain` sends, finished or not.
pub open spec fn sends_small_decimals(chain: RecordBatchOperatorSpec, columns: Seq<usize>) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool, row: Row|
        #![trigger chain.can_send(sent, is_finished), rows_of_workers(sent).count(row)]
        chain.can_send(sent, is_finished) && rows_of_workers(sent).count(row) > 0
            ==> has_small_decimals(row, columns)
}

/// Whether `column_type` is one of decimals that pivot holds in 128 bits.
pub open spec fn is_wide_decimal(column_type: Type) -> bool {
    Decimal::can_read(column_type)
}

/// Whether the decimals of `columns` are small in every row of `batch`.
pub open spec fn holds_small_decimals(batch: RecordBatch, columns: Seq<usize>) -> bool {
    forall|row: int|
        0 <= row < batch.rows().len() ==> has_small_decimals(#[trigger] batch.rows()[row], columns)
}

/// Sends each batch on as it is. It never takes more than `most` rows in, nor a decimal in
/// `checked` that is not small. The columns of the batches have `types`.
pub open spec fn hands_on_up_to(most: nat, checked: Seq<usize>, types: Seq<Type>) -> OperatorDefinition<
    RecordBatch,
    RecordBatch,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch| batch.column_types() == types,
        allows: |history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool|
            {
                &&& forall|i: int|
                    0 <= i < history.len() ==> (#[trigger] history[i]).sent == seq![history[i].item]
                        && holds_small_decimals(history[i].item, checked)
                &&& all_rows(items_taken(history)).len() <= most
            },
    }
}

/// Whether `checked` are columns of wide decimals.
pub open spec fn can_be_checked(types: Seq<Type>, checked: Seq<usize>) -> bool {
    &&& has_columns(types, checked)
    &&& forall|i: int| 0 <= i < checked.len() ==> is_wide_decimal(types[#[trigger] checked[i] as int])
}

/// The operator of one worker: it counts the rows that it hands on, and reads the decimals that
/// it checks.
pub struct CountRows {
    most: u64,
    count: u64,
    checked: Vec<usize>,
    types: Ghost<Seq<Type>>,
    history: Ghost<Seq<Taken<RecordBatch, RecordBatch>>>,
}

impl operator::UnarySpecImpl<RecordBatch, RecordBatch> for CountRows {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        hands_on_up_to(self.most as nat, self.checked@, self.types@)
    }

    closed spec fn invariant(&self) -> bool {
        &&& can_be_checked(self.types@, self.checked@)
        &&& forall|i: int|
            0 <= i < self.history@.len() ==> (#[trigger] self.history@[i]).sent == seq![
                self.history@[i].item,
            ] && holds_small_decimals(self.history@[i].item, self.checked@)
        &&& all_rows(items_taken(self.history@)).len() == self.count
        &&& self.count <= self.most
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

/// Whether the decimals of `column` are small in every row of `batch`.
spec fn has_small_column(batch: RecordBatch, column: usize) -> bool {
    forall|row: int|
        0 <= row < batch.rows().len() ==> is_small(#[trigger] batch.rows()[row][column as int])
}

/// Whether the decimals of `columns` are small in every row of `batch`, whose columns have
/// `types`.
fn check_decimals(batch: &RecordBatch, columns: &Vec<usize>, Ghost(types): Ghost<Seq<Type>>) -> (are_small:
    bool)
    requires
        batch.column_types() == types,
        can_be_checked(types, columns@),
    ensures
        are_small ==> holds_small_decimals(*batch, columns@),
{
    let row_count = batch.count_rows();
    for checked in 0..columns.len()
        invariant
            batch.column_types() == types,
            can_be_checked(types, columns@),
            row_count == batch.rows().len(),
            forall|i: int| 0 <= i < checked ==> has_small_column(*batch, #[trigger] columns[i]),
    {
        let column = columns[checked];
        assert(is_wide_decimal(types[columns[checked as int] as int]));
        let values = batch.read_column::<Decimal>(column);
        for read in 0..row_count
            invariant
                row_count == batch.rows().len(),
                values@.len() == batch.rows().len(),
                forall|row: int|
                    0 <= row < batch.rows().len() ==> #[trigger] batch.rows()[row][column as int]
                        == value_or_null(values@[row]),
                forall|row: int| 0 <= row < read ==> is_small(#[trigger] batch.rows()[row][column as int]),
        {
            if let Some(value) = values.read(read) {
                if value.digits <= -SMALL_DECIMAL_LIMIT || value.digits >= SMALL_DECIMAL_LIMIT {
                    return false;
                }
            }
            assert(batch.rows()[read as int][column as int] == value_or_null(values@[read as int]));
        }
        assert(has_small_column(*batch, columns[checked as int]));
    }
    assert forall|row: int| 0 <= row < batch.rows().len() implies has_small_decimals(
        #[trigger] batch.rows()[row],
        columns@,
    ) by {
        assert forall|i: int| 0 <= i < columns.len() implies is_small(
            batch.rows()[row][#[trigger] columns[i] as int],
        ) by {
            assert(has_small_column(*batch, columns[i]));
        }
    }
    true
}

impl Unary<RecordBatch, RecordBatch> for CountRows {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        let ghost taken = batch;
        let row_count = batch.count_rows() as u64;
        if row_count > self.most - self.count {
            return Err(create_error("a step of the plan got more rows than it has room for"));
        }
        if !check_decimals(&batch, &self.checked, Ghost(self.types@)) {
            return Err(create_error("a step of the plan got a decimal with more digits than it adds up"));
        }
        self.count += row_count;
        sender.send(batch)?;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(sent =~= seq![taken]);
            self.history = Ghost(before.push(Taken { item: taken, sent }));
            taking_in_and_sending_goes_on(before, taken, sent);
            assert(items_taken(before).push(taken) =~= items_taken(before) + seq![taken]);
            rows_of_two_lists(items_taken(before), seq![taken]);
            rows_of_one(taken);
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

/// Creates the operator that counts rows, on the worker that runs it.
pub struct CountRowsFactory {
    pub most: u64,
    pub checked: Vec<usize>,
    pub types: Ghost<Seq<Type>>,
}

impl operator::UnaryFactorySpecImpl<RecordBatch, RecordBatch> for CountRowsFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        hands_on_up_to(self.most as nat, self.checked@, self.types@)
    }

    open spec fn can_build(&self) -> bool {
        can_be_checked(self.types@, self.checked@)
    }
}

impl UnaryFactory<RecordBatch, RecordBatch> for CountRowsFactory {
    type Unary = CountRows;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<CountRows> {
        proof {
            let nothing = Seq::<Taken<RecordBatch, RecordBatch>>::empty();
            assert(items_taken(nothing) =~= Seq::<RecordBatch>::empty());
            assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
        }
        Built::new(
            CountRows {
                most: self.most,
                count: 0,
                checked: self.checked,
                types: self.types,
                history: Ghost(Seq::empty()),
            },
        )
    }
}

/// A copy of a list of columns, for the operator of each worker to keep.
fn copy_columns(columns: &Vec<usize>) -> (copy: Vec<usize>)
    ensures
        copy@ == columns@,
{
    let mut copy: Vec<usize> = Vec::with_capacity(columns.len());
    for i in 0..columns.len()
        invariant
            copy.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] copy[j] == columns[j],
    {
        copy.push(columns[i]);
    }
    assert(copy@ =~= columns@);
    copy
}

proof fn count_rows_is_proved()
    ensures
        is_proved::<RecordBatch, RecordBatch, CountRows>(),
{
    assert forall|operator: CountRows| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

/// An operator that sends each batch on has sent the batches that it took in.
proof fn handed_on_batches_are_the_same(history: Seq<Taken<RecordBatch, RecordBatch>>)
    requires
        forall|i: int|
            0 <= i < history.len() ==> (#[trigger] history[i]).sent == seq![history[i].item],
    ensures
        items_sent(history) == items_taken(history),
    decreases history.len(),
{
    if history.len() == 0 {
        assert(items_sent(history) =~= Seq::<RecordBatch>::empty());
        assert(items_taken(history) =~= Seq::<RecordBatch>::empty());
    } else {
        let earlier = history.drop_last();
        let last = history.last();
        handed_on_batches_are_the_same(earlier);
        taking_in_and_sending_goes_on(earlier, last.item, last.sent);
        assert(history =~= earlier.push(Taken { item: last.item, sent: last.sent }));
        assert(items_sent(history) =~= items_taken(history));
    }
}

/// Workers that each sent at most `most` rows sent at most that many times their number.
proof fn workers_send_few_rows(sent: Seq<Seq<RecordBatch>>, most: nat)
    requires
        forall|w: int| 0 <= w < sent.len() ==> all_rows(#[trigger] sent[w]).len() <= most,
    ensures
        rows_of_workers(sent).len() <= most * sent.len(),
    decreases sent.len(),
{
    if sent.len() > 0 {
        let earlier = sent.drop_last();
        assert forall|w: int| 0 <= w < earlier.len() implies all_rows(#[trigger] earlier[w]).len()
            <= most by {
            assert(earlier[w] == sent[w]);
        }
        workers_send_few_rows(earlier, most);
        assert(all_rows(sent.last()).len() <= most) by {
            assert(sent.last() == sent[sent.len() - 1]);
        }
        assert(most * sent.len() == most * earlier.len() + most) by (nonlinear_arith)
            requires
                sent.len() == earlier.len() + 1,
        ;
    }
}

/// The rows of `chain` as they are, if each worker gets at most `most` of them and every decimal
/// in the columns `checked` is small: the query fails otherwise. The batches are in no order
/// after it.
pub fn count_rows_up_to(
    chain: RecordBatchOperatorSpec,
    most: u64,
    checked: Vec<usize>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (counted: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types),
        can_be_checked(types, checked@),
    ensures
        counted.worker_count() == chain.worker_count(),
        !counted.is_in_order(),
        sends_types(counted, types),
        sends_at_most(counted, most as nat * chain.worker_count()),
        sends_small_decimals(counted, checked@),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types) ==> sends_exactly(counted, rows, types),
{
    let dispatcher = chain.dispatcher();
    let worker_count = dispatcher.worker_count();
    let channels = stealable_fifo::<RecordBatch>(dispatcher.topology());
    let mut factories: Vec<CountRowsFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            can_be_checked(types, checked@),
            factories.len() == worker,
            forall|w: int|
                0 <= w < factories.len() ==> {
                    &&& (#[trigger] factories[w]).most == most
                    &&& factories[w].checked@ == checked@
                    &&& factories[w].types@ == types
                },
    {
        factories.push(CountRowsFactory { most, checked: copy_columns(&checked), types: Ghost(types) });
    }
    proof {
        count_rows_is_proved();
    }
    let ghost definitions = definitions_of(factories@);
    let ghost input = chain;
    let ghost definition = hands_on_up_to(most as nat, checked@, types);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, received: Seq<Seq<RecordBatch>>, w: int, i: int|
            sent.len() == input.worker_count() && input.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w < received.len()
                && 0 <= i < received[w].len() implies (factories[w].definition().accepts)(
            received[w].take(i),
            #[trigger] received[w][i],
        ) by {
            assert(arrives_at_any_worker(sent, received, false));
            assert(have_types(sent, types));
            received_batches_have_types(sent, received, types);
        }
    }
    let counted = RecordBatchOperatorSpec::from_spec(chain.into_spec().chain(channels, factories));
    proof {
        assert forall|next_sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            counted.can_send(next_sent, is_finished) implies {
            &&& have_types(next_sent, types)
            &&& rows_of_workers(next_sent).len() <= most as nat * input.worker_count()
            &&& forall|row: Row| #[trigger]
                rows_of_workers(next_sent).count(row) > 0 ==> has_small_decimals(row, checked@)
            &&& is_finished ==> exists|sent: Seq<Seq<RecordBatch>>| #[trigger]
                input.can_send(sent, true) && rows_of_workers(sent) == rows_of_workers(next_sent)
        } by {
            let (sent, received) = choose|
                sent: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& sent.len() == input.worker_count()
                    &&& #[trigger] input.can_send(sent, is_finished)
                    &&& #[trigger] channels.can_deliver(sent, received, is_finished)
                    &&& operators_can_send(definitions, received, next_sent, is_finished)
                };
            assert(arrives_at_any_worker(sent, received, is_finished));
            assert(have_types(sent, types));
            received_batches_have_types(sent, received, types);
            assert forall|w: int| 0 <= w < next_sent.len() implies {
                &&& #[trigger] next_sent[w] == received[w]
                &&& all_rows(next_sent[w]).len() <= most
                &&& forall|j: int|
                    0 <= j < next_sent[w].len() ==> holds_small_decimals(
                        #[trigger] next_sent[w][j],
                        checked@,
                    )
            } by {
                assert(definitions[w] == definition);
                assert(operator_can_send(definitions[w], received[w], next_sent[w], is_finished));
                let history = choose|history: Seq<Taken<RecordBatch, RecordBatch>>|
                    {
                        &&& #[trigger] (definitions[w].allows)(history, is_finished)
                        &&& items_taken(history) == received[w]
                        &&& items_sent(history) == next_sent[w]
                    };
                handed_on_batches_are_the_same(history);
                assert forall|j: int| 0 <= j < next_sent[w].len() implies holds_small_decimals(
                    #[trigger] next_sent[w][j],
                    checked@,
                ) by {
                    assert(next_sent[w][j] == history[j].item);
                }
            }
            assert(next_sent =~= received);
            workers_send_few_rows(next_sent, most as nat);
            assert forall|row: Row| #[trigger]
                rows_of_workers(next_sent).count(row) > 0 implies has_small_decimals(
                row,
                checked@,
            ) by {
                rows_of_workers_are_rows_of_batches(next_sent);
                let all = next_sent.flatten_alt();
                let i = find_item_with_row(all, rows_in(), row);
                each_item_is_in_a_list(next_sent, i);
                let (w, j) = choose|w: int, j: int|
                    0 <= w < next_sent.len() && 0 <= j < next_sent[w].len()
                        && #[trigger] next_sent[w][j] == all[i];
                let batch = all[i];
                assert(holds_small_decimals(next_sent[w][j], checked@));
                assert(batch.rows().to_multiset().count(row) > 0);
                assert(batch.rows().contains(row));
                let position = batch.rows().index_of(row);
                assert(batch.rows()[position] == row);
            }
            if is_finished {
                same_rows_arrive(sent, received);
            }
        }
        assert forall|rows: Rows| #[trigger] sends_exactly(input, rows, types) implies
            sends_exactly(counted, rows, types) by {
            assert forall|next_sent: Seq<Seq<RecordBatch>>| #[trigger]
                counted.can_send(next_sent, true) implies rows_of_workers(next_sent) == rows by {
                let sent = choose|sent: Seq<Seq<RecordBatch>>| #[trigger]
                    input.can_send(sent, true) && rows_of_workers(sent) == rows_of_workers(
                        next_sent,
                    );
            }
        }
    }
    counted
}

} // verus!
