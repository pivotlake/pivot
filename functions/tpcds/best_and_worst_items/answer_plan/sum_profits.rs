//! The operator that keeps, on each worker, the sum and the count of the profits of the sales
//! it gets that a scan of the query keeps, for each group of them.

use super::key_sums::{KeySums, decimal_value, is_keyed_row};
use super::profit_rows::{conditions, is_kept_row, kept_rows_are_those_that_pass, sale_types};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    WorkStatus,
};
use planner::types::Type;
use sql_semantics::examples::partial_results::passing_rows_in;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What one worker summed for the sales that one of the scans keeps.
pub struct Partial {
    /// Which scan the sales are of: the one that only keeps sales without a key, or the other.
    pub only_null_keys: bool,
    pub sums: KeySums,
}

impl Partial {
    pub open spec fn is_right(&self, store: Value) -> bool {
        &&& self.sums.is_right()
        &&& forall|row: Row| #[trigger]
            self.sums.rows@.count(row) > 0 ==> is_kept_row(row, self.only_null_keys, store)
    }
}

/// The sales that a partial result is for.
pub open spec fn rows_summed() -> spec_fn(Partial) -> Rows {
    |partial: Partial| partial.sums.rows@
}

/// The same, if it is of this scan.
pub open spec fn rows_of_scan(only_null_keys: bool) -> spec_fn(Partial) -> Rows {
    |partial: Partial|
        if partial.only_null_keys == only_null_keys {
            partial.sums.rows@
        } else {
            Multiset::empty()
        }
}

/// Whether a scan keeps a sale.
pub open spec fn passes(only_null_keys: bool, store: Value) -> spec_fn(Row) -> bool {
    |row: Row| passes_all(conditions(only_null_keys, store), row)
}

/// Sends sums for the sales it took in that the scan keeps, with each of them in one partial
/// result.
pub open spec fn sums_profits(only_null_keys: bool, store: Value) -> OperatorDefinition<
    RecordBatch,
    Partial,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch|
            batch.column_types() == sale_types(),
        allows: |history: Seq<Taken<RecordBatch, Partial>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(store)
                        && sent[i].only_null_keys == only_null_keys
                &&& is_finished ==> rows_of_items(sent, rows_summed()) == rows_of_items(
                    items_taken(history),
                    passing_rows_in(passes(only_null_keys, store)),
                )
            },
    }
}

/// The passing rows among one more row are those among the rows before it, and that row if it
/// passes.
proof fn the_next_row_passes_or_not(rows: Seq<Row>, i: int, passes: spec_fn(Row) -> bool)
    requires
        0 <= i < rows.len(),
    ensures
        rows.take(i + 1).to_multiset().filter(passes) == if passes(rows[i]) {
            rows.take(i).to_multiset().filter(passes).insert(rows[i])
        } else {
            rows.take(i).to_multiset().filter(passes)
        },
{
    let earlier = rows.take(i).to_multiset();
    assert(rows.take(i + 1) =~= rows.take(i).push(rows[i]));
    if passes(rows[i]) {
        assert(earlier.insert(rows[i]).filter(passes) =~= earlier.filter(passes).insert(rows[i]));
    } else {
        assert(earlier.insert(rows[i]).filter(passes) =~= earlier.filter(passes));
    }
}

/// Adds the sales of a batch that the scan keeps to `sums`.
fn add_kept_sales(
    sums: &mut KeySums,
    batch: &RecordBatch,
    only_null_keys: bool,
    store: Option<i32>,
) -> (result: UnaryResult<()>)
    requires
        old(sums).is_right(),
        batch.column_types() == sale_types(),
        forall|row: Row| #[trigger]
            old(sums).rows@.count(row) > 0 ==> is_kept_row(
                row,
                only_null_keys,
                value_or_null(store),
            ),
    ensures
        result is Ok ==> {
            &&& final(sums).is_right()
            &&& final(sums).rows@ == old(sums).rows@.add(
                batch.rows().to_multiset().filter(passes(only_null_keys, value_or_null(store))),
            )
            &&& forall|row: Row| #[trigger]
                final(sums).rows@.count(row) > 0 ==> is_kept_row(
                    row,
                    only_null_keys,
                    value_or_null(store),
                )
        },
{
    let ghost rows = batch.rows();
    let ghost before = old(sums).rows@;
    let ghost store_value = value_or_null(store);
    let ghost is_kept = passes(only_null_keys, store_value);
    let ghost profit_type = sale_types()[2];
    let with_digits = batch.reinterpret_column(2, Type::Int64)?;
    let stores = batch.read_column::<i32>(0);
    let keys = batch.read_column::<i32>(1);
    let profits = with_digits.read_column::<i64>(2);
    let store_keys = stores.as_slice();
    let row_count = batch.count_rows();
    let (has_store, store_key) = match store {
        Some(store_key) => (true, store_key),
        None => (false, 0),
    };
    proof {
        batch.values_have_their_types();
        assert(rows.take(0) =~= Seq::<Row>::empty());
        assert(before.add(rows.take(0).to_multiset().filter(is_kept)) =~= before);
        assert forall|j: int| 0 <= j < rows.len() implies (#[trigger] rows[j])[2] == decimal_value(
            profits@[j],
        ) by {
            let changed = with_digits.rows()[j];
            assert(changed == rows[j].update(2, reinterpret(rows[j][2], profit_type, Type::Int64)));
            assert(changed[2] == value_or_null(profits@[j]));
        }
    }
    for i in 0..row_count
        invariant
            row_count == rows.len(),
            stores@.len() == rows.len(),
            keys@.len() == rows.len(),
            profits@.len() == rows.len(),
            store_keys.len() == rows.len(),
            forall|j: int|
                0 <= j < rows.len() && stores@[j] is Some ==> #[trigger] store_keys[j]
                    == stores@[j]->Some_0,
            forall|j: int|
                0 <= j < rows.len() ==> {
                    &&& (#[trigger] rows[j]).len() == 3
                    &&& rows[j][0] == value_or_null(stores@[j])
                    &&& rows[j][1] == value_or_null(keys@[j])
                    &&& rows[j][2] == decimal_value(profits@[j])
                },
            store_value == value_or_null(store),
            has_store == (store is Some),
            has_store ==> store == Some(store_key),
            is_kept == passes(only_null_keys, store_value),
            sums.is_right(),
            sums.rows@ == before.add(rows.take(i as int).to_multiset().filter(is_kept)),
            forall|row: Row| #[trigger]
                sums.rows@.count(row) > 0 ==> is_kept_row(row, only_null_keys, store_value),
    {
        let ghost row = rows[i as int];
        let ghost earlier = sums.rows@;
        proof {
            the_next_row_passes_or_not(rows, i as int, is_kept);
            kept_rows_are_those_that_pass(row, only_null_keys, store_value);
        }
        // Where the store is NULL, the slice can have anything, so that is looked at for the
        // few sales whose store seems to be the right one.
        if has_store && store_keys[i as usize] == store_key && stores.read(i).is_some() {
            let key = keys.read(i);
            if !only_null_keys || key.is_none() {
                if let Err(message) = sums.add_row(key, profits.read(i), Ghost(row)) {
                    return Err(create_error(message));
                }
                proof {
                    assert(is_kept(row));
                    let passing = rows.take(i as int).to_multiset().filter(is_kept);
                    assert(before.add(passing).insert(row) =~= before.add(passing.insert(row)));
                }
            } else {
                assert(!is_kept(row));
            }
        } else {
            assert(!is_kept(row));
        }
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    Ok(())
}

pub struct SumProfits {
    only_null_keys: bool,
    /// The store whose sales are kept, where `None` is NULL.
    store: Option<i32>,
    /// What the sales have that were taken in since the last sums were sent.
    sums: KeySums,
    has_unsent_sales: bool,
    history: Ghost<Seq<Taken<RecordBatch, Partial>>>,
}

impl SumProfits {
    fn create(only_null_keys: bool, store: Option<i32>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == sums_profits(only_null_keys, value_or_null(store)),
            operator.history() == Seq::<Taken<RecordBatch, Partial>>::empty(),
    {
        let operator = SumProfits {
            only_null_keys,
            store,
            sums: KeySums::new(),
            has_unsent_sales: false,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
            let nothing = Multiset::<Row>::empty();
            assert(nothing.add(nothing) =~= nothing);
        }
        operator
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            !self.has_unsent_sales ==> (self.definition().allows)(self.history(), true),
    {
        if !self.has_unsent_sales {
            let sent = rows_of_items(items_sent(self.history@), rows_summed());
            assert(sent.add(Multiset::empty()) =~= sent);
        }
    }
}

impl operator::UnarySpecImpl<RecordBatch, Partial> for SumProfits {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, Partial> {
        sums_profits(self.only_null_keys, value_or_null(self.store))
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        let store = value_or_null(self.store);
        &&& self.sums.is_right()
        &&& forall|row: Row| #[trigger]
            self.sums.rows@.count(row) > 0 ==> is_kept_row(row, self.only_null_keys, store)
        &&& forall|i: int|
            0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(store) && sent[i].only_null_keys
                == self.only_null_keys
        &&& rows_of_items(sent, rows_summed()).add(self.sums.rows@) == rows_of_items(
            items_taken(self.history@),
            passing_rows_in(passes(self.only_null_keys, store)),
        )
        &&& self.has_unsent_sales ==> self.history@.len() > 0
        &&& !self.has_unsent_sales ==> self.sums.rows@ == Multiset::<Row>::empty()
            && self.sums.slots@.len() == 0
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, Partial>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, Partial> for SumProfits {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<Partial>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost is_kept = passes(self.only_null_keys, value_or_null(self.store));
        add_kept_sales(&mut self.sums, &batch, self.only_null_keys, self.store)?;
        self.has_unsent_sales = true;
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            taking_in_goes_on(before.history@, batch);
            let taken = items_taken(before.history@);
            assert(taken.push(batch).drop_last() =~= taken);
            let sent = rows_of_items(items_sent(before.history@), rows_summed());
            let kept = batch.rows().to_multiset().filter(is_kept);
            assert(passing_rows_in(is_kept)(batch) == kept);
            assert(sent.add(self.sums.rows@) =~= sent.add(before.sums.rows@).add(kept));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<Partial>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the sums.
    fn finish(&mut self, sender: &mut dyn Sender<Partial>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        if !self.has_unsent_sales {
            return Ok(true);
        }
        let mut sums = KeySums::new();
        core::mem::swap(&mut self.sums, &mut sums);
        let partial = Partial { only_null_keys: self.only_null_keys, sums };
        let ghost sent_partial = partial;
        sender.send(partial)?;
        self.has_unsent_sales = false;
        self.history = Ghost(continue_history(before.history@, seq![sent_partial]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![sent_partial]);
            sending_goes_on(before.history@, seq![sent_partial]);
            let sent = items_sent(before.history@);
            assert(sent + seq![sent_partial] =~= sent.push(sent_partial));
            assert(sent.push(sent_partial).drop_last() =~= sent);
            let summed = rows_of_items(sent.push(sent_partial), rows_summed());
            assert(summed.add(Multiset::empty()) =~= summed);
        }
        Ok(true)
    }
}

pub proof fn sum_profits_is_proved()
    ensures
        is_proved::<RecordBatch, Partial, SumProfits>(),
{
    assert forall|operator: SumProfits|
        #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {
        operator.sends_what_is_defined();
    }
}

/// Creates the operator of one worker.
pub struct SumProfitsFactory {
    pub only_null_keys: bool,
    pub store: Option<i32>,
}

impl operator::UnaryFactorySpecImpl<RecordBatch, Partial> for SumProfitsFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, Partial> {
        sums_profits(self.only_null_keys, value_or_null(self.store))
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RecordBatch, Partial> for SumProfitsFactory {
    type Unary = SumProfits;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<SumProfits> {
        Built::new(SumProfits::create(self.only_null_keys, self.store))
    }
}

} // verus!
