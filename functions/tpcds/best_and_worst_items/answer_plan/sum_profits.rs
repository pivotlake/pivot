//! The operator that keeps, on each worker, the sum and the count of the profits of the scanned
//! sales it gets that each of the two scans of the query keeps, for each group of them.

use super::key_sums::{KeySums, decimal_value};
use super::profit_rows::{
    a_scanned_sale_passes_as_its_sale, is_kept_row, kept_of_scanned, kept_rows_are_those_that_pass,
    sale_of_scanned, sale_row, scanned_conditions, scanned_types,
};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    WorkStatus,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::operator::{filter, passes_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What one worker summed for the sales that each of the two scans of the query keeps.
pub struct Partial {
    /// The sums of each item, for the sales of the store.
    pub items: KeySums,
    /// The sums of the sales of the store without an address, which are one group.
    pub of_store: KeySums,
}

impl Partial {
    pub open spec fn is_right(&self, store: Value) -> bool {
        &&& self.items.is_right()
        &&& self.of_store.is_right()
        &&& forall|row: Row| #[trigger]
            self.items.rows@.count(row) > 0 ==> is_kept_row(row, false, store)
        &&& forall|row: Row| #[trigger]
            self.of_store.rows@.count(row) > 0 ==> is_kept_row(row, true, store)
    }
}

/// The sales that a partial result is for, of one of the scans: the one that only keeps sales
/// without a key, or the other.
pub open spec fn rows_of_scan(only_null_keys: bool) -> spec_fn(Partial) -> Rows {
    |partial: Partial|
        if only_null_keys {
            partial.of_store.rows@
        } else {
            partial.items.rows@
        }
}

/// The sales of a batch that a scan of the query keeps, as that scan has them.
pub open spec fn kept_sales_in(only_null_keys: bool, store: Value) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| kept_of_scanned(rows_in()(batch), only_null_keys, store)
}

/// Sends sums for the sales it took in that each scan of the query keeps, with each of them in
/// one partial result.
pub open spec fn sums_profits(store: Value) -> OperatorDefinition<RecordBatch, Partial> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch|
            batch.column_types() == scanned_types(),
        allows: |history: Seq<Taken<RecordBatch, Partial>>, is_finished: bool|
            {
                let sent = items_sent(history);
                let taken = items_taken(history);
                &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(store)
                &&& is_finished ==> {
                    &&& rows_of_items(sent, rows_of_scan(false)) == rows_of_items(
                        taken,
                        kept_sales_in(false, store),
                    )
                    &&& rows_of_items(sent, rows_of_scan(true)) == rows_of_items(
                        taken,
                        kept_sales_in(true, store),
                    )
                }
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

/// The sales that a scan of the query keeps among one more scanned sale are those among the
/// sales before it, and what the scan has of that sale if it keeps it.
proof fn the_next_sale_is_kept_or_not(rows: Seq<Row>, i: int, only_null_keys: bool, store: Value)
    requires
        0 <= i < rows.len(),
    ensures
        kept_of_scanned(rows.take(i + 1).to_multiset(), only_null_keys, store) == if passes_all(
            scanned_conditions(only_null_keys, store),
            rows[i],
        ) {
            kept_of_scanned(rows.take(i).to_multiset(), only_null_keys, store).insert(
                sale_row(rows[i], only_null_keys),
            )
        } else {
            kept_of_scanned(rows.take(i).to_multiset(), only_null_keys, store)
        },
{
    let conditions = scanned_conditions(only_null_keys, store);
    let passes = |row: Row| passes_all(conditions, row);
    the_next_row_passes_or_not(rows, i, passes);
    a_scanned_sale_passes_as_its_sale(rows[i], only_null_keys, store);
    project_adds_a_row(
        rows.take(i).to_multiset().filter(passes),
        sale_of_scanned(only_null_keys),
        rows[i],
    );
}

/// Adds the scanned sales of a batch that the scans of the query keep: to `items` what the scan
/// of the store's sales has of them, and to `of_store` what the scan of its sales without an
/// address has.
fn add_kept_sales(
    items: &mut KeySums,
    of_store: &mut KeySums,
    batch: &RecordBatch,
    store: Option<i32>,
) -> (result: UnaryResult<()>)
    requires
        old(items).is_right(),
        old(of_store).is_right(),
        batch.column_types() == scanned_types(),
        forall|row: Row| #[trigger]
            old(items).rows@.count(row) > 0 ==> is_kept_row(row, false, value_or_null(store)),
        forall|row: Row| #[trigger]
            old(of_store).rows@.count(row) > 0 ==> is_kept_row(row, true, value_or_null(store)),
    ensures
        result is Ok ==> {
            &&& final(items).is_right()
            &&& final(of_store).is_right()
            &&& final(items).rows@ == old(items).rows@.add(
                kept_of_scanned(batch.rows().to_multiset(), false, value_or_null(store)),
            )
            &&& final(of_store).rows@ == old(of_store).rows@.add(
                kept_of_scanned(batch.rows().to_multiset(), true, value_or_null(store)),
            )
            &&& forall|row: Row| #[trigger]
                final(items).rows@.count(row) > 0 ==> is_kept_row(row, false, value_or_null(store))
            &&& forall|row: Row| #[trigger]
                final(of_store).rows@.count(row) > 0 ==> is_kept_row(
                    row,
                    true,
                    value_or_null(store),
                )
        },
{
    let ghost rows = batch.rows();
    let ghost items_before = old(items).rows@;
    let ghost of_store_before = old(of_store).rows@;
    let ghost store_value = value_or_null(store);
    let ghost profit_type = scanned_types()[3];
    let with_digits = batch.reinterpret_column(3, Type::Int64)?;
    let stores = batch.read_column::<i32>(0);
    let item_keys = batch.read_column::<i32>(1);
    let addresses = batch.read_column::<i32>(2);
    let profits = with_digits.read_column::<i64>(3);
    let store_keys = stores.as_slice();
    let row_count = batch.count_rows();
    let (has_store, store_key) = match store {
        Some(store_key) => (true, store_key),
        None => (false, 0),
    };
    proof {
        batch.values_have_their_types();
        let nothing = Multiset::<Row>::empty();
        assert(rows.take(0) =~= Seq::<Row>::empty());
        assert(rows.take(0).to_multiset() =~= nothing);
        assert(filter(nothing, scanned_conditions(false, store_value)) =~= nothing);
        assert(filter(nothing, scanned_conditions(true, store_value)) =~= nothing);
        assert(items_before.add(nothing) =~= items_before);
        assert(of_store_before.add(nothing) =~= of_store_before);
        assert forall|j: int| 0 <= j < rows.len() implies (#[trigger] rows[j])[3] == decimal_value(
            profits@[j],
        ) by {
            let changed = with_digits.rows()[j];
            assert(changed == rows[j].update(3, reinterpret(rows[j][3], profit_type, Type::Int64)));
            assert(changed[3] == value_or_null(profits@[j]));
        }
    }
    for i in 0..row_count
        invariant
            row_count == rows.len(),
            stores@.len() == rows.len(),
            item_keys@.len() == rows.len(),
            addresses@.len() == rows.len(),
            profits@.len() == rows.len(),
            store_keys.len() == rows.len(),
            forall|j: int|
                0 <= j < rows.len() && stores@[j] is Some ==> #[trigger] store_keys[j]
                    == stores@[j]->Some_0,
            forall|j: int|
                0 <= j < rows.len() ==> {
                    &&& (#[trigger] rows[j]).len() == 4
                    &&& rows[j][0] == value_or_null(stores@[j])
                    &&& rows[j][1] == value_or_null(item_keys@[j])
                    &&& rows[j][2] == value_or_null(addresses@[j])
                    &&& rows[j][3] == decimal_value(profits@[j])
                },
            store_value == value_or_null(store),
            has_store == (store is Some),
            has_store ==> store == Some(store_key),
            items.is_right(),
            of_store.is_right(),
            items.rows@ == items_before.add(
                kept_of_scanned(rows.take(i as int).to_multiset(), false, store_value),
            ),
            of_store.rows@ == of_store_before.add(
                kept_of_scanned(rows.take(i as int).to_multiset(), true, store_value),
            ),
            forall|row: Row| #[trigger]
                items.rows@.count(row) > 0 ==> is_kept_row(row, false, store_value),
            forall|row: Row| #[trigger]
                of_store.rows@.count(row) > 0 ==> is_kept_row(row, true, store_value),
    {
        let ghost row = rows[i as int];
        let ghost item_sale = sale_row(row, false);
        let ghost store_sale = sale_row(row, true);
        let ghost kept_items = kept_of_scanned(
            rows.take(i as int).to_multiset(),
            false,
            store_value,
        );
        let ghost kept_of_store = kept_of_scanned(
            rows.take(i as int).to_multiset(),
            true,
            store_value,
        );
        proof {
            the_next_sale_is_kept_or_not(rows, i as int, false, store_value);
            the_next_sale_is_kept_or_not(rows, i as int, true, store_value);
            a_scanned_sale_passes_as_its_sale(row, false, store_value);
            a_scanned_sale_passes_as_its_sale(row, true, store_value);
            kept_rows_are_those_that_pass(item_sale, false, store_value);
            kept_rows_are_those_that_pass(store_sale, true, store_value);
        }
        // Where the store is NULL, the slice can have anything, so that is looked at for the
        // few sales whose store seems to be the right one.
        if has_store && store_keys[i as usize] == store_key && stores.read(i).is_some() {
            let profit = profits.read(i);
            if let Err(message) = items.add_row(item_keys.read(i), profit, Ghost(item_sale)) {
                return Err(create_error(message));
            }
            proof {
                assert(is_kept_row(item_sale, false, store_value));
                assert(items_before.add(kept_items).insert(item_sale) =~= items_before.add(
                    kept_items.insert(item_sale),
                ));
            }
            let address = addresses.read(i);
            if address.is_none() {
                if let Err(message) = of_store.add_row(address, profit, Ghost(store_sale)) {
                    return Err(create_error(message));
                }
                proof {
                    assert(is_kept_row(store_sale, true, store_value));
                    assert(of_store_before.add(kept_of_store).insert(store_sale)
                        =~= of_store_before.add(kept_of_store.insert(store_sale)));
                }
            } else {
                assert(!is_kept_row(store_sale, true, store_value));
            }
        } else {
            assert(!is_kept_row(item_sale, false, store_value));
            assert(!is_kept_row(store_sale, true, store_value));
        }
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    Ok(())
}

pub struct SumProfits {
    /// The store whose sales are kept, where `None` is NULL.
    store: Option<i32>,
    /// What the sales of each item have that were taken in since the last sums were sent.
    items: KeySums,
    /// The same for the sales without an address, which are one group.
    of_store: KeySums,
    has_unsent_sales: bool,
    history: Ghost<Seq<Taken<RecordBatch, Partial>>>,
}

impl SumProfits {
    fn create(store: Option<i32>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == sums_profits(value_or_null(store)),
            operator.history() == Seq::<Taken<RecordBatch, Partial>>::empty(),
    {
        let operator = SumProfits {
            store,
            items: KeySums::new(),
            of_store: KeySums::new(),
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
            let of_items = rows_of_items(items_sent(self.history@), rows_of_scan(false));
            let of_the_store = rows_of_items(items_sent(self.history@), rows_of_scan(true));
            assert(of_items.add(Multiset::empty()) =~= of_items);
            assert(of_the_store.add(Multiset::empty()) =~= of_the_store);
        }
    }
}

impl operator::UnarySpecImpl<RecordBatch, Partial> for SumProfits {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, Partial> {
        sums_profits(value_or_null(self.store))
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        let taken = items_taken(self.history@);
        let store = value_or_null(self.store);
        &&& self.items.is_right()
        &&& self.of_store.is_right()
        &&& forall|row: Row| #[trigger]
            self.items.rows@.count(row) > 0 ==> is_kept_row(row, false, store)
        &&& forall|row: Row| #[trigger]
            self.of_store.rows@.count(row) > 0 ==> is_kept_row(row, true, store)
        &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(store)
        &&& rows_of_items(sent, rows_of_scan(false)).add(self.items.rows@) == rows_of_items(
            taken,
            kept_sales_in(false, store),
        )
        &&& rows_of_items(sent, rows_of_scan(true)).add(self.of_store.rows@) == rows_of_items(
            taken,
            kept_sales_in(true, store),
        )
        &&& self.has_unsent_sales ==> self.history@.len() > 0
        &&& !self.has_unsent_sales ==> {
            &&& self.items.rows@ == Multiset::<Row>::empty()
            &&& self.of_store.rows@ == Multiset::<Row>::empty()
        }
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
        let ghost store = value_or_null(self.store);
        add_kept_sales(&mut self.items, &mut self.of_store, &batch, self.store)?;
        self.has_unsent_sales = true;
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            taking_in_goes_on(before.history@, batch);
            let taken = items_taken(before.history@);
            assert(taken.push(batch).drop_last() =~= taken);
            let sent = items_sent(before.history@);
            let of_items = rows_of_items(sent, rows_of_scan(false));
            let kept_items = kept_sales_in(false, store)(batch);
            assert(of_items.add(self.items.rows@) =~= of_items.add(before.items.rows@).add(
                kept_items,
            ));
            let of_the_store = rows_of_items(sent, rows_of_scan(true));
            let kept_of_store = kept_sales_in(true, store)(batch);
            assert(of_the_store.add(self.of_store.rows@) =~= of_the_store.add(
                before.of_store.rows@,
            ).add(kept_of_store));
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
        let mut items = KeySums::new();
        core::mem::swap(&mut self.items, &mut items);
        let mut of_store = KeySums::new();
        core::mem::swap(&mut self.of_store, &mut of_store);
        let partial = Partial { items, of_store };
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
            let of_items = rows_of_items(sent.push(sent_partial), rows_of_scan(false));
            let of_the_store = rows_of_items(sent.push(sent_partial), rows_of_scan(true));
            assert(of_items.add(Multiset::empty()) =~= of_items);
            assert(of_the_store.add(Multiset::empty()) =~= of_the_store);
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
    pub store: Option<i32>,
}

impl operator::UnaryFactorySpecImpl<RecordBatch, Partial> for SumProfitsFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, Partial> {
        sums_profits(value_or_null(self.store))
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RecordBatch, Partial> for SumProfitsFactory {
    type Unary = SumProfits;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<SumProfits> {
        Built::new(SumProfits::create(self.store))
    }
}

} // verus!
