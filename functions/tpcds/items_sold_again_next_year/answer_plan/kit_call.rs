//! The step of a plan that calls one of pivot's functions for each row: a `project` that keeps
//! every column and adds one with what the function returns. Nothing is known about a function
//! of pivot but that it returns the same for the same arguments, so the step calls pivot's code.

use super::kit_rows::{
    copy_columns, evaluate_all, mapped_rows_in, mapped_rows_of_batches_are_projected,
    projection_of_projection, sends_exactly, sends_projected, workers_send_rows_of_all_batches,
};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, RecordBatchOperatorSpec, Sender, Unary, UnaryError,
    UnaryFactory, UnaryResult, stealable_fifo,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    received_batches_have_types, rows_of_one, rows_of_two_lists, taking_in_and_sending_goes_on,
};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, ColumnValues, has_columns, pick_columns};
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
use sql_semantics::sql::expression::{Expression, evaluate, evaluate_operands};
use sql_semantics::sql::function::{FunctionEvaluator, PivotFunction};
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The expressions of the step: the `width` columns of a row as they are, and then what
/// `function` returns for the columns `arguments`.
pub open spec fn columns_and_call(width: nat, function: PivotFunction, arguments: Seq<usize>) -> Seq<
    Expression,
> {
    Seq::new(width, |i: int| Expression::Column(i)).push(
        Expression::Call { function, arguments: read_columns(arguments) },
    )
}

/// Some of the columns that the step sends, as a plan writes them: column `width` is the call
/// of `function`, and the others are the columns of the row.
pub open spec fn columns_with_call(
    picked: Seq<usize>,
    width: nat,
    function: PivotFunction,
    arguments: Seq<usize>,
) -> Seq<Expression> {
    picked.map_values(
        |column: usize|
            if column < width {
                Expression::Column(column as int)
            } else {
                Expression::Call { function, arguments: read_columns(arguments) }
            },
    )
}

/// The columns `picked` of the rows with the results of a call are one projection of the rows,
/// which has the call among its expressions.
pub proof fn picked_columns_have_the_call(
    rows: Rows,
    picked: Seq<usize>,
    width: nat,
    function: PivotFunction,
    arguments: Seq<usize>,
)
    requires
        forall|i: int| 0 <= i < picked.len() ==> #[trigger] picked[i] <= width,
    ensures
        project(
            project(rows, columns_and_call(width, function, arguments)),
            read_columns(picked),
        ) == project(rows, columns_with_call(picked, width, function, arguments)),
{
    let inner = columns_and_call(width, function, arguments);
    let outer = read_columns(picked);
    let both = columns_with_call(picked, width, function, arguments);
    assert forall|row: Row| #[trigger]
        evaluate_each(outer, evaluate_each(inner, row)) == evaluate_each(both, row) by {
        reveal_with_fuel(evaluate, 2);
        assert(evaluate_each(outer, evaluate_each(inner, row)) =~= evaluate_each(both, row));
    }
    projection_of_projection(rows, inner, outer, both);
}

/// Whether `function` can be called with the columns `arguments` of rows with `types`.
pub open spec fn can_be_called(function: PivotFunction, arguments: Seq<usize>, types: Seq<Type>) -> bool {
    &&& has_columns(types, arguments)
    &&& function.argument_types() == pick_columns(types, arguments)
}

/// Whether `called` is `batch` with one more column, which has the results of the call.
pub open spec fn has_call_results(
    called: RecordBatch,
    batch: RecordBatch,
    function: PivotFunction,
    arguments: Seq<usize>,
    types: Seq<Type>,
) -> bool {
    &&& called.rows() == batch.rows().map_values(
        evaluate_all(columns_and_call(types.len(), function, arguments)),
    )
    &&& called.column_types() == types.push(function.result_type())
}

/// Sends each batch with one more column, which has the results of the call. The columns of
/// the batches that it takes have `types`.
pub open spec fn appends_call(function: PivotFunction, arguments: Seq<usize>, types: Seq<Type>) -> OperatorDefinition<
    RecordBatch,
    RecordBatch,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch| batch.column_types() == types,
        allows: |history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool|
            forall|i: int|
                0 <= i < history.len() ==> {
                    &&& (#[trigger] history[i]).sent.len() == 1
                    &&& has_call_results(
                        history[i].sent[0],
                        history[i].item,
                        function,
                        arguments,
                        types,
                    )
                },
    }
}

/// The operator of one worker, with what it calls the function with.
pub struct CallFunction {
    evaluator: FunctionEvaluator,
    arguments: Vec<usize>,
    function: Ghost<PivotFunction>,
    types: Ghost<Seq<Type>>,
    history: Ghost<Seq<Taken<RecordBatch, RecordBatch>>>,
}

impl operator::UnarySpecImpl<RecordBatch, RecordBatch> for CallFunction {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        appends_call(self.function@, self.arguments@, self.types@)
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.evaluator.function() == self.function@
        &&& can_be_called(self.function@, self.arguments@, self.types@)
        &&& forall|i: int|
            0 <= i < self.history@.len() ==> {
                &&& (#[trigger] self.history@[i]).sent.len() == 1
                &&& has_call_results(
                    self.history@[i].sent[0],
                    self.history@[i].item,
                    self.function@,
                    self.arguments@,
                    self.types@,
                )
            }
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

/// `batch` with one more column, which has what the function of `evaluator` returns for the
/// columns `arguments` of each row.
fn append_call(
    batch: &RecordBatch,
    evaluator: &mut FunctionEvaluator,
    arguments: &Vec<usize>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (result: UnaryResult<RecordBatch>)
    requires
        batch.column_types() == types,
        can_be_called(old(evaluator).function(), arguments@, types),
    ensures
        final(evaluator).function() == old(evaluator).function(),
        result matches Ok(called) ==> has_call_results(
            called,
            *batch,
            old(evaluator).function(),
            arguments@,
            types,
        ),
{
    let ghost function = evaluator.function();
    let ghost expressions = columns_and_call(types.len(), function, arguments@);
    let row_count = batch.count_rows();
    let only_arguments = match batch.project(arguments.as_slice()) {
        Ok(only_arguments) => only_arguments,
        Err(_) => {
            return Err(create_error("a batch does not have the arguments of a function"));
        },
    };
    let results = only_arguments.call_function(evaluator)?;
    let ghost result_values = results.values();
    let columns = vec![results];
    let result_batch = RecordBatch::create(columns);
    let called = batch.join_columns(&result_batch);
    proof {
        reveal_with_fuel(evaluate, 2);
        batch.values_have_their_types();
        assert(called.column_types() =~= types.push(function.result_type()));
        assert forall|row: int| 0 <= row < batch.rows().len() implies #[trigger] called.rows()[row]
            == evaluate_each(expressions, batch.rows()[row]) by {
            let values = batch.rows()[row];
            assert(values.len() == types.len());
            assert(only_arguments.rows()[row] == pick_columns(values, arguments@));
            assert(evaluate_operands(read_columns(arguments@), values) =~= pick_columns(
                values,
                arguments@,
            ));
            assert(result_values[row] == function.call(only_arguments.rows()[row]));
            assert(result_batch.rows()[row] =~= seq![result_values[row]]);
            assert(called.rows()[row] == values + result_batch.rows()[row]);
            assert(called.rows()[row] =~= evaluate_each(expressions, values));
        }
        assert(called.rows() =~= batch.rows().map_values(evaluate_all(expressions)));
    }
    Ok(called)
}

impl Unary<RecordBatch, RecordBatch> for CallFunction {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        let ghost taken = batch;
        let called = append_call(&batch, &mut self.evaluator, &self.arguments, Ghost(self.types@))?;
        let ghost new_batch = called;
        sender.send(called)?;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(sent =~= seq![new_batch]);
            self.history = Ghost(before.push(Taken { item: taken, sent }));
            taking_in_and_sending_goes_on(before, taken, sent);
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

/// Creates the operator on the worker that runs it.
pub struct CallFunctionFactory {
    pub evaluator: FunctionEvaluator,
    pub arguments: Vec<usize>,
    pub types: Ghost<Seq<Type>>,
}

impl operator::UnaryFactorySpecImpl<RecordBatch, RecordBatch> for CallFunctionFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        appends_call(self.evaluator.function(), self.arguments@, self.types@)
    }

    open spec fn can_build(&self) -> bool {
        can_be_called(self.evaluator.function(), self.arguments@, self.types@)
    }
}

impl UnaryFactory<RecordBatch, RecordBatch> for CallFunctionFactory {
    type Unary = CallFunction;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<CallFunction> {
        let ghost function = self.evaluator.function();
        Built::new(
            CallFunction {
                evaluator: self.evaluator,
                arguments: self.arguments,
                function: Ghost(function),
                types: self.types,
                history: Ghost(Seq::empty()),
            },
        )
    }
}

proof fn call_function_is_proved()
    ensures
        is_proved::<RecordBatch, RecordBatch, CallFunction>(),
{
    assert forall|operator: CallFunction| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

/// What an operator that appends the results of a call to each batch has sent: the mapped rows
/// of the batches that it took in, in batches with one more column.
proof fn one_operator_sends_call_results(
    history: Seq<Taken<RecordBatch, RecordBatch>>,
    function: PivotFunction,
    arguments: Seq<usize>,
    types: Seq<Type>,
)
    requires
        forall|i: int|
            0 <= i < history.len() ==> {
                &&& (#[trigger] history[i]).sent.len() == 1
                &&& has_call_results(history[i].sent[0], history[i].item, function, arguments, types)
            },
    ensures
        forall|i: int|
            0 <= i < items_sent(history).len() ==> (#[trigger] items_sent(history)[i]).column_types()
                == types.push(function.result_type()),
        all_rows(items_sent(history)).to_multiset() == rows_of_items(
            items_taken(history),
            mapped_rows_in(evaluate_all(columns_and_call(types.len(), function, arguments))),
        ),
    decreases history.len(),
{
    let mapped_rows = mapped_rows_in(
        evaluate_all(columns_and_call(types.len(), function, arguments)),
    );
    if history.len() == 0 {
        assert(items_sent(history) =~= Seq::<RecordBatch>::empty());
        assert(items_taken(history) =~= Seq::<RecordBatch>::empty());
        assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::<Row>::empty());
    } else {
        let earlier = history.drop_last();
        let Taken { item, sent } = history.last();
        assert(history =~= earlier.push(Taken { item, sent }));
        assert forall|i: int| 0 <= i < earlier.len() implies {
            &&& (#[trigger] earlier[i]).sent.len() == 1
            &&& has_call_results(earlier[i].sent[0], earlier[i].item, function, arguments, types)
        } by {
            assert(earlier[i] == history[i]);
        }
        one_operator_sends_call_results(earlier, function, arguments, types);
        taking_in_and_sending_goes_on(earlier, item, sent);
        rows_of_two_lists(items_sent(earlier), sent);
        vstd::seq_lib::lemma_multiset_commutative(all_rows(items_sent(earlier)), all_rows(sent));
        let taken = items_taken(earlier);
        assert(taken.push(item).drop_last() =~= taken);
        assert(rows_of_items(taken.push(item), mapped_rows) == rows_of_items(taken, mapped_rows).add(
            mapped_rows(item),
        ));
        let last = history[history.len() - 1];
        assert(last.sent.len() == 1 && has_call_results(
            last.sent[0],
            last.item,
            function,
            arguments,
            types,
        ));
        assert(sent =~= seq![sent[0]]);
        rows_of_one(sent[0]);
        assert(all_rows(sent) == sent[0].rows());
        assert(mapped_rows(item) == sent[0].rows().to_multiset());
        assert(items_sent(history) == items_sent(earlier) + sent);
        assert(items_taken(history) == taken.push(item));
        assert(all_rows(items_sent(history)).to_multiset() =~= all_rows(
            items_sent(earlier),
        ).to_multiset().add(all_rows(sent).to_multiset()));
        assert forall|i: int| 0 <= i < items_sent(history).len() implies (
        #[trigger] items_sent(history)[i]).column_types() == types.push(function.result_type()) by {
            if i < items_sent(earlier).len() {
                assert(items_sent(history)[i] == items_sent(earlier)[i]);
            }
        }
    }
}

/// `project(chain, columns_and_call(..))`: the rows of `chain` with one more column, which has
/// what `function` returns for the columns `arguments` of the row. The query fails if the
/// function does. The batches are in no order after it.
pub fn call_function(
    chain: RecordBatchOperatorSpec,
    function: &PivotFunction,
    arguments: Vec<usize>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (called: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types),
        can_be_called(*function, arguments@, types),
    ensures
        called.worker_count() == chain.worker_count(),
        !called.is_in_order(),
        sends_types(called, types.push(function.result_type())),
        sends_projected(called, chain, columns_and_call(types.len(), *function, arguments@)),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types) ==> sends_exactly(
                called,
                project(rows, columns_and_call(types.len(), *function, arguments@)),
                types.push(function.result_type()),
            ),
{
    let ghost input = chain;
    let ghost expressions = columns_and_call(types.len(), *function, arguments@);
    let ghost result_types = types.push(function.result_type());
    let ghost definition = appends_call(*function, arguments@, types);
    let dispatcher = chain.dispatcher();
    let worker_count = dispatcher.worker_count();
    let channels = stealable_fifo::<RecordBatch>(dispatcher.topology());
    let mut factories: Vec<CallFunctionFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            can_be_called(*function, arguments@, types),
            factories.len() == worker,
            forall|w: int|
                0 <= w < factories.len() ==> {
                    &&& (#[trigger] factories[w]).evaluator.function() == *function
                    &&& factories[w].arguments@ == arguments@
                    &&& factories[w].types@ == types
                },
    {
        factories.push(
            CallFunctionFactory {
                evaluator: function.create_evaluator(),
                arguments: copy_columns(&arguments),
                types: Ghost(types),
            },
        );
    }
    proof {
        call_function_is_proved();
    }
    let ghost definitions = definitions_of(factories@);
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
    let called = RecordBatchOperatorSpec::from_spec(chain.into_spec().chain(channels, factories));
    proof {
        assert forall|next_sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            called.can_send(next_sent, is_finished) implies {
            &&& have_types(next_sent, result_types)
            &&& is_finished ==> exists|sent: Seq<Seq<RecordBatch>>| #[trigger]
                input.can_send(sent, true) && rows_of_workers(next_sent) == project(
                    rows_of_workers(sent),
                    expressions,
                )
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
            let mapped_rows = mapped_rows_in(evaluate_all(expressions));
            assert forall|w: int| 0 <= w < next_sent.len() implies {
                &&& all_rows(#[trigger] next_sent[w]).to_multiset() == rows_of_items(
                    received[w],
                    mapped_rows,
                )
                &&& forall|j: int|
                    0 <= j < next_sent[w].len() ==> (#[trigger] next_sent[w][j]).column_types()
                        == result_types
            } by {
                assert(definitions[w] == definition);
                assert(operator_can_send(definitions[w], received[w], next_sent[w], is_finished));
                let history = choose|history: Seq<Taken<RecordBatch, RecordBatch>>|
                    {
                        &&& #[trigger] (definitions[w].allows)(history, is_finished)
                        &&& items_taken(history) == received[w]
                        &&& items_sent(history) == next_sent[w]
                    };
                one_operator_sends_call_results(history, *function, arguments@, types);
            }
            if is_finished {
                workers_send_rows_of_all_batches(sent, received, next_sent, mapped_rows);
                mapped_rows_of_batches_are_projected(sent, expressions);
            }
        }
        assert forall|rows: Rows| #[trigger] sends_exactly(input, rows, types) implies
            sends_exactly(called, project(rows, expressions), result_types) by {
            assert forall|next_sent: Seq<Seq<RecordBatch>>| #[trigger]
                called.can_send(next_sent, true) implies rows_of_workers(next_sent) == project(
                rows,
                expressions,
            ) by {
                let sent = choose|sent: Seq<Seq<RecordBatch>>| #[trigger]
                    input.can_send(sent, true) && rows_of_workers(next_sent) == project(
                        rows_of_workers(sent),
                        expressions,
                    );
            }
        }
    }
    called
}

} // verus!
