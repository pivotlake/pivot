//! The operator that counts, on each worker, how often the sales it gets are joined. It starts
//! once the keys of the three small tables are there.

use super::key_counts::{KeyCounts, keys_of_rows, null_is_no_key, rows_of_table};
use super::keys::PassingKeys;
use super::page_select_rows::{AllowedKeys, KeySet, are_filters_of};
use super::totals::{count_key, total, total_takes_the_next_row, totals_add_up};
use super::visits::{JoinedRows, weight_of_sale};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The number that `KeepKeys` gives the keys of each table.
pub const STORES: u8 = 0;

pub const HOUSEHOLDS: u8 = 1;

pub const TIMES: u8 = 2;

/// The rows of each table that passed, for the keys that were sent of them.
pub open spec fn rows_joined(items: Seq<PassingKeys>) -> JoinedRows {
    JoinedRows {
        households: rows_of_items(items, rows_of_table(HOUSEHOLDS)),
        times: rows_of_items(items, rows_of_table(TIMES)),
        stores: rows_of_items(items, rows_of_table(STORES)),
    }
}

/// Whether `items` are right, and have the keys of `joined`.
pub open spec fn are_keys_of(items: Seq<PassingKeys>, joined: JoinedRows) -> bool {
    &&& forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).is_right()
    &&& rows_joined(items) == joined
}

/// The keys that are joined with some row: of the times, of the households and of the stores.
pub open spec fn key_sets_of(joined: JoinedRows) -> Seq<KeySet> {
    seq![keys_of_rows(joined.times), keys_of_rows(joined.households), keys_of_rows(joined.stores)]
}

/// How many rows of each table have a key.
pub struct KeyLookups {
    households: KeyCounts,
    times: KeyCounts,
    stores: KeyCounts,
}

impl KeyLookups {
    pub closed spec fn is_right(&self, joined: JoinedRows) -> bool {
        &&& self.households.is_right() && self.households.rows() == joined.households
        &&& self.times.is_right() && self.times.rows() == joined.times
        &&& self.stores.is_right() && self.stores.rows() == joined.stores
    }

    /// Fails with what is wrong if the keys of a table cannot be counted.
    pub fn create(items: &[PassingKeys]) -> (result: Result<Self, &'static str>)
        requires
            forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).is_right(),
        ensures
            result matches Ok(lookups) ==> lookups.is_right(rows_joined(items@)),
    {
        let households = KeyCounts::create(items, HOUSEHOLDS)?;
        let times = KeyCounts::create(items, TIMES)?;
        let stores = KeyCounts::create(items, STORES)?;
        Ok(KeyLookups { households, times, stores })
    }

    /// The keys that are joined with some row, as the filters of a scan: of the times, of the
    /// households and of the stores.
    pub fn list_allowed_keys(&self, joined: Ghost<JoinedRows>) -> (filters: Vec<AllowedKeys>)
        requires
            self.is_right(joined@),
        ensures
            are_filters_of(filters@, key_sets_of(joined@)),
    {
        vec![
            self.times.list_allowed_keys(),
            self.households.list_allowed_keys(),
            self.stores.list_allowed_keys(),
        ]
    }

    /// Whether any time that is joined has the key.
    #[inline]
    pub fn has_time(&self, time: i32, joined: Ghost<JoinedRows>) -> (has: bool)
        requires
            self.is_right(joined@),
        ensures
            has == (count_key(joined@.times, Value::Integer(time as int)) != 0),
    {
        self.times.has_key(time)
    }

    /// How often a sale with these keys is counted, where `None` is NULL.
    #[inline]
    pub fn weigh(&self, time: Option<i32>, household: Option<i32>, store: Option<i32>, joined: Ghost<JoinedRows>, sale: Ghost<Row>) -> (weight: u64)
        requires
            self.is_right(joined@),
            sale@[0] == value_or_null(time),
            sale@[1] == value_or_null(household),
            sale@[2] == value_or_null(store),
        ensures
            weight == weight_of_sale(joined@)(sale@),
            weight <= MAX_WEIGHT,
    {
        let of_store = self.stores.count(store) as u64;
        let of_time = self.times.count(time) as u64;
        let of_household = self.households.count(household) as u64;
        assert(of_store * of_time <= 255 * 255) by (nonlinear_arith)
            requires
                of_store <= 255,
                of_time <= 255,
        ;
        let of_both = of_store * of_time;
        assert(of_both * of_household <= 65025 * 255) by (nonlinear_arith)
            requires
                of_both <= 65025,
                of_household <= 255,
        ;
        of_both * of_household
    }
}

/// A sale whose time is not that of any row is joined with nothing.
proof fn a_sale_at_no_time_is_not_counted(joined: JoinedRows, sale: Row)
    requires
        count_key(joined.times, sale[0]) == 0,
    ensures
        weight_of_sale(joined)(sale) == 0,
{
    let of_store = count_key(joined.stores, sale[2]);
    let of_time = count_key(joined.times, sale[0]);
    let of_household = count_key(joined.households, sale[1]);
    assert(of_store * of_time * of_household == 0) by (nonlinear_arith)
        requires
            of_time == 0,
    ;
}

/// The most that one sale can count for.
pub const MAX_WEIGHT: u64 = 16581375;

/// What one worker counted, for the sales in `rows`.
pub struct PartialCount {
    pub count: u64,
    pub rows: Ghost<Rows>,
}

impl PartialCount {
    pub open spec fn is_right(self, joined: JoinedRows) -> bool {
        self.count == total(self.rows@, weight_of_sale(joined))
    }
}

pub open spec fn rows_counted() -> spec_fn(PartialCount) -> Rows {
    |partial: PartialCount| partial.rows@
}

/// The types of the keys of a sale: of its time, its household and its store.
pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32]
}

/// Sends counts of the sales it took in, each sale counted once.
pub open spec fn counts_visits(joined: JoinedRows) -> OperatorDefinition<RecordBatch, PartialCount> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch|
            batch.column_types() == sale_types(),
        allows: |history: Seq<Taken<RecordBatch, PartialCount>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(joined)
                &&& is_finished ==> rows_of_items(sent, rows_counted()) == rows_of_items(
                    items_taken(history),
                    rows_in(),
                )
            },
    }
}

pub struct CountVisits {
    /// What is wrong, if the keys cannot be counted. No sale can be counted then.
    lookups: Result<KeyLookups, &'static str>,
    /// What the sales count for that were taken in since the last count was sent.
    count: u64,
    has_unsent_sales: bool,
    joined: Ghost<JoinedRows>,
    /// The sales that `count` is for.
    rows: Ghost<Rows>,
    history: Ghost<Seq<Taken<RecordBatch, PartialCount>>>,
}

impl CountVisits {
    pub fn create(keys: AllSent<PassingKeys>, joined: Ghost<JoinedRows>) -> (operator: Self)
        requires
            are_keys_of(keys@, joined@),
        ensures
            operator.invariant(),
            operator.definition() == counts_visits(joined@),
            operator.history() == Seq::<Taken<RecordBatch, PartialCount>>::empty(),
    {
        let lookups = KeyLookups::create(keys.as_slice());
        let operator = CountVisits {
            lookups,
            count: 0,
            has_unsent_sales: false,
            joined,
            rows: Ghost(Multiset::empty()),
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
            let nothing = Multiset::<Row>::empty();
            assert(nothing.add(nothing) =~= nothing);
            assert(rows_joined(keys@) == joined@);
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
            let sent = rows_of_items(items_sent(self.history@), rows_counted());
            assert(sent.add(Multiset::empty()) =~= sent);
        }
    }
}

impl operator::UnarySpecImpl<RecordBatch, PartialCount> for CountVisits {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialCount> {
        counts_visits(self.joined@)
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        &&& self.lookups matches Ok(lookups) ==> lookups.is_right(self.joined@)
        &&& self.count == total(self.rows@, weight_of_sale(self.joined@))
        &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(self.joined@)
        &&& rows_of_items(sent, rows_counted()).add(self.rows@) == rows_of_items(
            items_taken(self.history@),
            rows_in(),
        )
        &&& self.has_unsent_sales ==> self.history@.len() > 0
        &&& !self.has_unsent_sales ==> self.rows@ == Multiset::<Row>::empty()
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, PartialCount>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, PartialCount> for CountVisits {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<PartialCount>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost rows = batch.rows();
        let ghost joined = self.joined@;
        let ghost weight = weight_of_sale(joined);
        let lookups = match &self.lookups {
            Ok(lookups) => lookups,
            Err(message) => {
                return Err(create_error(*message));
            },
        };
        let times = batch.read_column::<i32>(0);
        let households = batch.read_column::<i32>(1);
        let stores = batch.read_column::<i32>(2);
        let time_keys = times.as_slice();
        let row_count = batch.count_rows();
        let mut count: u64 = 0;
        assert(rows.take(0) =~= Seq::empty());
        for i in 0..row_count
            invariant
                row_count == rows.len(),
                times@.len() == rows.len(),
                households@.len() == rows.len(),
                stores@.len() == rows.len(),
                forall|j: int|
                    0 <= j < rows.len() ==> {
                        &&& (#[trigger] rows[j])[0] == value_or_null(times@[j])
                        &&& rows[j][1] == value_or_null(households@[j])
                        &&& rows[j][2] == value_or_null(stores@[j])
                    },
                time_keys.len() == rows.len(),
                forall|j: int|
                    0 <= j < rows.len() && times@[j] is Some ==> #[trigger] time_keys[j]
                        == times@[j]->Some_0,
                lookups.is_right(joined),
                weight == weight_of_sale(joined),
                count == total(rows.take(i as int).to_multiset(), weight),
                count <= i * MAX_WEIGHT,
        {
            proof {
                total_takes_the_next_row(rows, i as int, weight);
            }
            // Where the time is NULL, the key can be anything, and the sale is weighed as one
            // without a time.
            if lookups.has_time(time_keys[i as usize], Ghost(joined)) {
                let of_sale = lookups.weigh(
                    times.read(i),
                    households.read(i),
                    stores.read(i),
                    Ghost(joined),
                    Ghost(rows[i as int]),
                );
                count = count + of_sale;
            } else {
                proof {
                    let sale = rows[i as int];
                    assert(sale[0] == value_or_null(times@[i as int]));
                    match times@[i as int] {
                        Some(time) => {
                            assert(time_keys[i as int] == time);
                            assert(sale[0] == Value::Integer(time as int));
                        },
                        None => {
                            null_is_no_key(joined.times);
                        },
                    }
                    a_sale_at_no_time_is_not_counted(joined, sale);
                }
            }
        }
        if count > u64::MAX - self.count {
            return Err(create_error("there are more visits than a count has room for"));
        }
        self.count = self.count + count;
        self.has_unsent_sales = true;
        self.rows = Ghost(before.rows@.add(rows.to_multiset()));
        self.history = Ghost(before.history@.push(Taken { item: batch, sent: Seq::empty() }));
        proof {
            assert(rows.take(rows.len() as int) =~= rows);
            totals_add_up(before.rows@, rows.to_multiset(), weight);
            taking_in_goes_on(before.history@, batch);
            let taken = items_taken(before.history@);
            assert(taken.push(batch).drop_last() =~= taken);
            let sent = rows_of_items(items_sent(before.history@), rows_counted());
            assert(sent.add(self.rows@) =~= rows_of_items(taken.push(batch), rows_in()));
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<PartialCount>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the count.
    fn finish(&mut self, sender: &mut dyn Sender<PartialCount>) -> (result: UnaryResult<bool>)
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
        let partial = PartialCount { count: self.count, rows: Ghost(self.rows@) };
        sender.send(partial)?;
        self.count = 0;
        self.has_unsent_sales = false;
        self.rows = Ghost(Multiset::empty());
        self.history = Ghost(continue_history(before.history@, seq![partial]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![partial]);
            sending_goes_on(before.history@, seq![partial]);
            let sent = items_sent(before.history@);
            assert(sent + seq![partial] =~= sent.push(partial));
            assert(sent.push(partial).drop_last() =~= sent);
            let counted = rows_of_items(sent.push(partial), rows_counted());
            assert(counted.add(Multiset::empty()) =~= counted);
        }
        Ok(true)
    }
}

pub proof fn count_visits_is_proved()
    ensures
        is_proved::<RecordBatch, PartialCount, CountVisits>(),
{
    assert forall|operator: CountVisits|
        #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
