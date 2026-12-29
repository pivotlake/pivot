//! The operator that counts the sales of one worker in each group, once the tables that the
//! sales are looked up in are read.

use super::delay_counts::{
    Group, PARTS, are_counts_of, has_one_more, is_counted, no_sales_have_no_counts,
    one_more_sale_is_counted,
};
use super::delay_rows::{Query, are_sale_rows, is_sale_row};
use super::key_groups::NO_GROUP;
use super::keyed_rows::passing_rows_are_some_rows;
use super::lookups::{LookupTables, Lookups, TableBatch, are_tables_of, query_of};
use super::scan_sales::{DateBounds, sale_types};
use crate::{accepts_constant_types, accepts_constants};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column::is_marked;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, create_error, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::sql::function::FunctionEvaluator;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The counts of some sales, with what they were looked up in.
pub struct PartialCounts {
    pub lookups: Lookups,
    pub counts: Vec<u64>,
    /// The sales that were counted.
    pub sales: Ghost<Rows>,
}

impl PartialCounts {
    pub open spec fn is_right(&self, query: Query) -> bool {
        &&& self.lookups.is_right()
        &&& self.lookups.query@ == query
        &&& are_counts_of(self.counts@, self.lookups.names(), query, self.lookups.cases, self.sales@)
        &&& are_sale_rows(self.sales@)
    }
}

pub open spec fn sales_counted() -> spec_fn(PartialCounts) -> Rows {
    |partial: PartialCounts| partial.sales@
}

/// Sends counts that are right, and by the end those of all sales that it took in.
pub open spec fn counts_delays(query: Query) -> OperatorDefinition<RecordBatch, PartialCounts> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch|
            batch.column_types() == sale_types(),
        allows: |history: Seq<Taken<RecordBatch, PartialCounts>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right(query)
                &&& is_finished ==> rows_of_items(sent, sales_counted()) == rows_of_items(
                    items_taken(history),
                    rows_in(),
                )
            },
    }
}

/// Counts one more sale of a group, which is in some of the cases.
#[inline(always)]
fn count_sale(counts: &mut Vec<u64>, first: usize, in_cases: &[bool; 5])
    requires
        first + PARTS <= old(counts).len(),
        forall|i: int| first <= i < first + PARTS ==> #[trigger] old(counts)[i] < u64::MAX,
    ensures
        final(counts).len() == old(counts).len(),
        forall|i: int|
            0 <= i < old(counts).len() ==> #[trigger] final(counts)[i] == old(counts)[i] + if i
                == first || (first < i < first + PARTS && in_cases[i - first - 1]) {
                1int
            } else {
                0int
            },
{
    // The last one first, so that only this one is checked to be in the list.
    counts.set(first + 5, counts[first + 5] + count_one(in_cases[4]));
    counts.set(first + 4, counts[first + 4] + count_one(in_cases[3]));
    counts.set(first + 3, counts[first + 3] + count_one(in_cases[2]));
    counts.set(first + 2, counts[first + 2] + count_one(in_cases[1]));
    counts.set(first + 1, counts[first + 1] + count_one(in_cases[0]));
    counts.set(first, counts[first] + 1);
}

/// One if it is the case, and zero otherwise.
#[inline(always)]
fn count_one(is_the_case: bool) -> (count: u64)
    ensures
        count == if is_the_case {
            1int
        } else {
            0int
        },
{
    if is_the_case {
        1
    } else {
        0
    }
}

/// If all of five lists of marks are set, each of them is.
proof fn all_marks_are_set(first: u8, second: u8, third: u8, fourth: u8, fifth: u8)
    requires
        first & second & third & fourth & fifth == u8::MAX,
    ensures
        forall|i: int|
            0 <= i < 8 ==> #[trigger] is_marked(first, i) && is_marked(second, i) && is_marked(
                third,
                i,
            ) && is_marked(fourth, i) && is_marked(fifth, i),
{
    assert(first == 0xff && second == 0xff && third == 0xff && fourth == 0xff && fifth == 0xff)
        by (bit_vector)
        requires
            first & second & third & fourth & fifth == 0xffu8,
    ;
    assert forall|i: int| 0 <= i < 8 implies #[trigger] is_marked(u8::MAX, i) by {
        let shift = i as u8;
        assert((0xffu8 >> shift) & 1 == 1) by (bit_vector)
            requires
                shift < 8,
        ;
    }
}

pub struct CountDelays {
    /// None if the tables could not be read, and once the counts are sent.
    lookups: Option<Lookups>,
    /// Why the tables could not be read.
    failure: Option<UnaryError>,
    counts: Vec<u64>,
    /// How many sales were counted.
    sale_count: u64,
    /// Whether a batch of sales came.
    has_batches: bool,
    is_sent: bool,
    sales: Ghost<Rows>,
    query: Ghost<Query>,
    history: Ghost<Seq<Taken<RecordBatch, PartialCounts>>>,
}

impl CountDelays {
    /// Reads the tables, publishes the first and the last of the dates, and starts with no sales.
    pub fn create(
        tables: AllSent<TableBatch>,
        constants: RecordBatch,
        evaluator: FunctionEvaluator,
        bounds: DateBounds,
        lookup_tables: Ghost<LookupTables>,
    ) -> (operator: Self)
        requires
            are_tables_of(tables@, lookup_tables@),
            bounds.are_of(
                query_of(lookup_tables@, constants.rows()[0], evaluator.function()).ship_dates,
            ),
            constants.rows().len() == 1,
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
            evaluator.function().argument_types() == seq![Type::Utf8],
            evaluator.function().result_type() == Type::Utf8,
        ensures
            operator.invariant(),
            operator.definition() == counts_delays(
                query_of(lookup_tables@, constants.rows()[0], evaluator.function()),
            ),
            operator.history() == Seq::<Taken<RecordBatch, PartialCounts>>::empty(),
    {
        let ghost query = query_of(lookup_tables@, constants.rows()[0], evaluator.function());
        let mut evaluator = evaluator;
        let mut counts = Vec::new();
        let built = match Lookups::build(tables.as_slice(), &constants, &mut evaluator, lookup_tables) {
            Ok(lookups) => match lookups.publish_dates(&bounds) {
                Ok(()) => Ok(lookups),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        let (lookups, failure) = match built {
            Ok(lookups) => {
                let ghost names = lookups.names();
                let count = lookups.group_count * PARTS;
                while counts.len() < count
                    invariant
                        forall|i: int| 0 <= i < counts.len() ==> counts[i] == 0,
                        counts.len() <= count,
                        count == lookups.group_count * PARTS,
                        lookups.is_right(),
                        lookups.query@ == query,
                        names == lookups.names(),
                    decreases count - counts.len(),
                {
                    counts.push(0u64);
                }
                proof {
                    no_sales_have_no_counts(counts@, names, query, lookups.cases);
                }
                (Some(lookups), None)
            },
            Err(error) => (None, Some(error)),
        };
        let operator = CountDelays {
            lookups,
            failure,
            counts,
            sale_count: 0,
            has_batches: false,
            is_sent: false,
            sales: Ghost(Multiset::empty()),
            query: Ghost(query),
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }
}

impl operator::UnarySpecImpl<RecordBatch, PartialCounts> for CountDelays {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PartialCounts> {
        counts_delays(self.query@)
    }

    closed spec fn invariant(&self) -> bool {
        if self.is_sent {
            (counts_delays(self.query@).allows)(self.history@, true)
        } else {
            &&& items_sent(self.history@) == Seq::<PartialCounts>::empty()
            &&& self.has_batches == (self.history@.len() > 0)
            &&& match self.lookups {
                Some(lookups) => {
                    &&& lookups.is_right()
                    &&& lookups.query@ == self.query@
                    &&& are_counts_of(
                        self.counts@,
                        lookups.names(),
                        self.query@,
                        lookups.cases,
                        self.sales@,
                    )
                    &&& are_sale_rows(self.sales@)
                    &&& self.sales@ == rows_of_items(items_taken(self.history@), rows_in())
                    &&& self.sales@.len() == self.sale_count
                },
                None => self.history@.len() == 0,
            }
        }
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, PartialCounts>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, PartialCounts> for CountDelays {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<PartialCounts>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost query = self.query@;
        let ghost earlier = self.sales@;
        if self.is_sent {
            return Err(create_error("a batch of sales came after the counts were sent"));
        }
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let Some(lookups) = &self.lookups else {
            return Err(create_error("the tables could not be read"));
        };
        let ghost names = lookups.names();
        let ghost cases = lookups.cases;
        let count = batch.count_rows();
        if self.sale_count > u64::MAX - count as u64 {
            return Err(create_error("there are too many sales to count"));
        }
        let ship_dates = batch.read_column::<i32>(0);
        let warehouses = batch.read_column::<i32>(1);
        let ship_modes = batch.read_column::<i32>(2);
        let call_centers = batch.read_column::<i32>(3);
        let sold_dates = batch.read_column::<i32>(4);
        let ship_date_values = ship_dates.as_slice();
        let warehouse_values = warehouses.as_slice();
        let ship_mode_values = ship_modes.as_slice();
        let call_center_values = call_centers.as_slice();
        let sold_date_values = sold_dates.as_slice();
        // Whether no column is NULL in the rows from the current one to `whole_until`.
        let mut is_whole = false;
        let mut whole_until: u32 = 0;
        let mut counts = Vec::new();
        core::mem::swap(&mut counts, &mut self.counts);
        proof {
            batch.values_have_their_types();
            lookups.names_are_those_of_the_query();
            assert(batch.rows().take(0) =~= Seq::empty());
            assert(earlier.add(Seq::<Row>::empty().to_multiset()) =~= earlier);
        }
        for r in 0..count
            invariant
                lookups.is_right(),
                lookups.query@ == query,
                names == lookups.names(),
                cases == lookups.cases,
                names.are_distinct(),
                count == batch.rows().len(),
                ship_dates@.len() == count,
                warehouses@.len() == count,
                ship_modes@.len() == count,
                call_centers@.len() == count,
                sold_dates@.len() == count,
                ship_date_values.len() == count,
                warehouse_values.len() == count,
                ship_mode_values.len() == count,
                call_center_values.len() == count,
                sold_date_values.len() == count,
                forall|row: int|
                    0 <= row < count && ship_dates@[row] is Some
                        ==> #[trigger] ship_date_values[row] == ship_dates@[row]->Some_0,
                forall|row: int|
                    0 <= row < count && warehouses@[row] is Some
                        ==> #[trigger] warehouse_values[row] == warehouses@[row]->Some_0,
                forall|row: int|
                    0 <= row < count && ship_modes@[row] is Some
                        ==> #[trigger] ship_mode_values[row] == ship_modes@[row]->Some_0,
                forall|row: int|
                    0 <= row < count && call_centers@[row] is Some
                        ==> #[trigger] call_center_values[row] == call_centers@[row]->Some_0,
                forall|row: int|
                    0 <= row < count && sold_dates@[row] is Some
                        ==> #[trigger] sold_date_values[row] == sold_dates@[row]->Some_0,
                r <= whole_until <= count || (r == 0 && whole_until == 0),
                is_whole ==> forall|row: int|
                    r <= row < whole_until ==> {
                        &&& (#[trigger] ship_dates@[row]) is Some
                        &&& warehouses@[row] is Some
                        &&& ship_modes@[row] is Some
                        &&& call_centers@[row] is Some
                        &&& sold_dates@[row] is Some
                    },
                forall|row: int|
                    0 <= row < count ==> {
                        let sale = #[trigger] batch.rows()[row];
                        &&& sale.len() == 5
                        &&& sale[0] == value_or_null(ship_dates@[row])
                        &&& sale[1] == value_or_null(warehouses@[row])
                        &&& sale[2] == value_or_null(ship_modes@[row])
                        &&& sale[3] == value_or_null(call_centers@[row])
                        &&& sale[4] == value_or_null(sold_dates@[row])
                    },
                are_sale_rows(earlier),
                earlier.len() + count <= u64::MAX,
                are_counts_of(
                    counts@,
                    names,
                    query,
                    cases,
                    earlier.add(batch.rows().take(r as int).to_multiset()),
                ),
                are_sale_rows(earlier.add(batch.rows().take(r as int).to_multiset())),
        {
            let ghost sale = batch.rows()[r as int];
            let ghost counted = earlier.add(batch.rows().take(r as int).to_multiset());
            let ghost counts_before = counts@;
            proof {
                assert(is_sale_row(sale));
                assert(batch.rows().take(r + 1) =~= batch.rows().take(r as int).push(sale));
                assert(counted.insert(sale) =~= earlier.add(
                    batch.rows().take(r + 1).to_multiset(),
                ));
                assert(counted.len() == earlier.len() + r);
            }
            if r == whole_until {
                if count - r >= 8 {
                    let start = r as usize;
                    let (first, second, third, fourth, fifth) = (
                        ship_dates.mark_values(start),
                        warehouses.mark_values(start),
                        ship_modes.mark_values(start),
                        call_centers.mark_values(start),
                        sold_dates.mark_values(start),
                    );
                    is_whole = first & second & third & fourth & fifth == u8::MAX;
                    whole_until = r + 8;
                    proof {
                        if is_whole {
                            all_marks_are_set(first, second, third, fourth, fifth);
                            assert forall|row: int| r <= row < whole_until implies {
                                &&& (#[trigger] ship_dates@[row]) is Some
                                &&& warehouses@[row] is Some
                                &&& ship_modes@[row] is Some
                                &&& call_centers@[row] is Some
                                &&& sold_dates@[row] is Some
                            } by {
                                let i = row - r;
                                assert(0 <= i < 8);
                                assert(start + i == row);
                                assert(is_marked(first, i));
                                assert(is_marked(second, i));
                                assert(is_marked(third, i));
                                assert(is_marked(fourth, i));
                                assert(is_marked(fifth, i));
                            }
                        }
                    }
                } else {
                    is_whole = false;
                    whole_until = count;
                }
            }
            let (ship_date, warehouse, ship_mode, call_center, sold_date) = if is_whole {
                let row = r as usize;
                (
                    Some(ship_date_values[row]),
                    Some(warehouse_values[row]),
                    Some(ship_mode_values[row]),
                    Some(call_center_values[row]),
                    Some(sold_date_values[row]),
                )
            } else {
                (
                    ship_dates.read(r),
                    warehouses.read(r),
                    ship_modes.read(r),
                    call_centers.read(r),
                    sold_dates.read(r),
                )
            };
            let (part, group) = lookups.find_part(
                ship_date,
                warehouse,
                ship_mode,
                call_center,
                sold_date,
                Ghost(sale),
            );
            if part.slot != NO_GROUP {
                let slot = part.slot as usize;
                let in_cases = part.in_cases;
                proof {
                    names.slots_are_in_range(group@);
                    assert forall|i: int| slot * PARTS <= i < slot * PARTS + PARTS implies #[trigger] counts[i]
                        < u64::MAX by {
                        let part = i - slot * PARTS;
                        assert(i == names.place_of(group@, part));
                        passing_rows_are_some_rows(
                            counted,
                            is_counted(query, cases, names.key_of(group@), part),
                        );
                    }
                }
                count_sale(&mut counts, slot * PARTS, &in_cases);
                proof {
                    assert(has_one_more(counts_before, counts@, names, group@, in_cases@));
                    one_more_sale_is_counted(
                        counts_before,
                        counts@,
                        names,
                        query,
                        cases,
                        counted,
                        sale,
                        Some(group@),
                        in_cases@,
                    );
                }
            } else {
                proof {
                    one_more_sale_is_counted(
                        counts_before,
                        counts@,
                        names,
                        query,
                        cases,
                        counted,
                        sale,
                        None,
                        Seq::empty(),
                    );
                }
            }
        }
        self.counts = counts;
        self.sale_count = self.sale_count + count as u64;
        self.has_batches = true;
        proof {
            assert(batch.rows().take(count as int) =~= batch.rows());
            let all = earlier.add(batch.rows().to_multiset());
            self.sales = Ghost(all);
            self.history = Ghost(before.push(Taken { item: batch, sent: Seq::empty() }));
            assert(sent_between(sender.sent(), sender.sent()) =~= Seq::empty());
            taking_in_goes_on::<RecordBatch, PartialCounts>(before, batch);
            let taken = items_taken(before);
            assert(taken.push(batch).drop_last() =~= taken);
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<PartialCounts>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = self.history@;
        let ghost query = self.query@;
        proof {
            nothing_was_sent(before, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if !self.has_batches {
            self.is_sent = true;
            proof {
                assert(items_taken(before) =~= Seq::empty());
            }
            return Ok(true);
        }
        let Some(lookups) = self.lookups.take() else {
            return Err(create_error("the tables could not be read"));
        };
        let mut counts = Vec::new();
        core::mem::swap(&mut counts, &mut self.counts);
        let partial = PartialCounts { lookups, counts, sales: Ghost(self.sales@) };
        let ghost sent_before = sender.sent();
        sender.send(partial)?;
        self.is_sent = true;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(sent =~= seq![partial]);
            sending_goes_on(before, sent);
            self.history = Ghost(continue_history(before, sent));
            assert(items_sent(self.history@) =~= seq![partial]);
            rows_of_one_item(partial, sales_counted());
        }
        Ok(true)
    }
}

pub proof fn count_delays_is_proved()
    ensures
        is_proved::<RecordBatch, PartialCounts, CountDelays>(),
{
    assert forall|operator: CountDelays| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

} // verus!
