//! The operator that reads the sales a worker gets, once all dates are there: it looks up the year
//! of each sale, and sends those of the two years to the workers that have their customers.

use super::conditions::year_after;
use super::row_facts::has_key_below;
use super::sale_rows::{
    are_date_rows, dates_in_years, digits_are_what_was_paid, is_sale_row, one_more_sale_is_read,
    paid_value, sale_in_year, sale_is_on_its_date, sale_types, sale_without_date_is_left_out,
    sales_in_years,
};
use super::sales_chunks::{
    PaidEntry, SalesChunk, are_entries_for, entry_row, entry_rows, is_entry_for, rows_in_chunk,
};
use super::year_lookup::{YearLookup, are_dates_of, are_years_of};
use super::year_totals::key_count;
use sql_semantics::facts::arrivals::{rows_in, taking_in_and_sending_goes_on};
use sql_semantics::facts::row_bags::{one_item_gets_more, rows_of_both, rows_of_items};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, is_proved, items_sent, items_taken,
    sent_between,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult};
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether a sale has the key of a customer. No customer has another key.
pub open spec fn is_for_a_customer() -> spec_fn(Row) -> bool {
    |row: Row| has_key_below(row, 0, key_count())
}

/// The sales of a batch in the two years, of those that have the key of a customer.
pub open spec fn customer_sales_in(dates: Rows) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| sales_in_years(rows_in()(batch), dates).filter(is_for_a_customer())
}

/// Whether `chunks` have the sales `rows`, each in a chunk for the worker of its customer.
pub open spec fn are_chunks_of(
    chunks: Seq<SalesChunk>,
    rows: Rows,
    years: Seq<Value>,
    kind: int,
    worker_count: int,
) -> bool {
    &&& forall|i: int|
        0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_right(worker_count) && chunks[i].kind
            == kind
    &&& rows_of_items(chunks, rows_in_chunk(years)) == rows
}

/// Sends every sale on one of `dates` that has the key of a customer once. `years` are the two
/// years that the dates are in.
pub open spec fn sends_sales(dates: Rows, years: Seq<Value>, kind: int, worker_count: int) -> OperatorDefinition<
    RecordBatch,
    SalesChunk,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, item: RecordBatch|
            {
                &&& item.column_types() == sale_types()
                &&& forall|i: int| 0 <= i < item.rows().len() ==> is_sale_row(#[trigger] item.rows()[i])
            },
        allows: |history: Seq<Taken<RecordBatch, SalesChunk>>, is_finished: bool|
            are_chunks_of(
                items_sent(history),
                rows_of_items(items_taken(history), customer_sales_in(dates)),
                years,
                kind,
                worker_count,
            ),
    }
}

spec fn rows_in_part(years: Seq<Value>) -> spec_fn(Vec<PaidEntry>) -> Rows {
    |part: Vec<PaidEntry>| entry_rows(part@, years).to_multiset()
}

/// Whether part `w` has only sales to customers of worker `w`.
spec fn are_parts(parts: Seq<Vec<PaidEntry>>, worker_count: int) -> bool {
    forall|w: int| 0 <= w < parts.len() ==> are_entries_for((#[trigger] parts[w])@, w, worker_count)
}

/// Splits the sales of a batch that are in the two years into a part for each worker.
fn split_sales(
    batch: &RecordBatch,
    lookup: &YearLookup,
    worker_count: usize,
    dates: Ghost<Rows>,
    years: Ghost<Seq<Value>>,
) -> (parts: Result<Vec<Vec<PaidEntry>>, UnaryError>)
    requires
        worker_count > 0,
        batch.column_types() == sale_types(),
        forall|i: int| 0 <= i < batch.rows().len() ==> is_sale_row(#[trigger] batch.rows()[i]),
        are_date_rows(dates@),
        lookup.is_right(dates@, years@),
    ensures
        parts matches Ok(parts) ==> {
            &&& parts.len() == worker_count
            &&& are_parts(parts@, worker_count as int)
            &&& rows_of_items(parts@, rows_in_part(years@)) == customer_sales_in(dates@)(*batch)
        },
{
    let ghost rows = batch.rows();
    let ghost rows_of = rows_in_part(years@);
    let ghost nothing = Multiset::<Row>::empty();
    let mut parts: Vec<Vec<PaidEntry>> = Vec::with_capacity(worker_count);
    for worker in 0..worker_count
        invariant
            parts.len() == worker,
            rows_of == rows_in_part(years@),
            rows_of_items(parts@, rows_of) == Multiset::<Row>::empty(),
            are_parts(parts@, worker_count as int),
    {
        let ghost before = parts@;
        let part: Vec<PaidEntry> = Vec::new();
        assert(entry_rows(part@, years@) =~= Seq::empty());
        parts.push(part);
        assert(parts@.drop_last() =~= before);
        assert(rows_of_items(parts@, rows_of) =~= Multiset::empty());
    }
    let with_digits = batch.reinterpret_column(2, Type::Int64)?;
    let customers = batch.read_column::<i32>(0);
    let date_keys = batch.read_column::<i32>(1);
    let paid = with_digits.read_column::<i64>(2);
    let row_count = batch.count_rows();
    proof {
        assert(rows.take(0) =~= Seq::empty());
        assert(rows.take(0).to_multiset() =~= nothing);
        super::sale_rows::no_sales_are_in_no_years(dates@);
        assert(nothing.filter(is_for_a_customer()) =~= nothing);
        assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i])[2] == paid_value(
            paid@[i],
        ) by {
            assert(is_sale_row(rows[i]));
            let digits = reinterpret(rows[i][2], sale_types()[2], Type::Int64);
            assert(batch.column_types()[2] == sale_types()[2]);
            assert(with_digits.rows()[i] == rows[i].update(2, digits));
            assert(with_digits.rows()[i][2] == digits);
            assert(value_or_null(paid@[i]) == with_digits.rows()[i][2]);
            digits_are_what_was_paid(rows[i], paid@[i]);
        }
    }
    for i in 0..row_count
        invariant
            worker_count > 0,
            rows == batch.rows(),
            row_count == rows.len(),
            customers@.len() == rows.len(),
            date_keys@.len() == rows.len(),
            paid@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& is_sale_row(#[trigger] rows[row])
                    &&& rows[row][0] == value_or_null(customers@[row])
                    &&& rows[row][1] == value_or_null(date_keys@[row])
                    &&& rows[row][2] == paid_value(paid@[row])
                },
            are_date_rows(dates@),
            lookup.is_right(dates@, years@),
            rows_of == rows_in_part(years@),
            nothing == Multiset::<Row>::empty(),
            parts.len() == worker_count,
            are_parts(parts@, worker_count as int),
            rows_of_items(parts@, rows_of) == sales_in_years(
                rows.take(i as int).to_multiset(),
                dates@,
            ).filter(is_for_a_customer()),
    {
        let ghost sale = rows[i as int];
        let ghost earlier = sales_in_years(rows.take(i as int).to_multiset(), dates@);
        let ghost one = sales_in_years(Multiset::singleton(sale), dates@);
        proof {
            one_more_sale_is_read(dates@, rows, i as int);
            assert(earlier.add(one).filter(is_for_a_customer()) =~= earlier.filter(
                is_for_a_customer(),
            ).add(one.filter(is_for_a_customer())));
        }
        let year = match date_keys.read(i) {
            Some(date) => {
                proof {
                    assert(lookup.knows(date as int, dates@, years@));
                }
                lookup.find(date)
            },
            None => None,
        };
        let Some(year) = year else {
            proof {
                sale_without_date_is_left_out(sale, dates@);
                assert(one.filter(is_for_a_customer()) =~= nothing);
                assert(earlier.filter(is_for_a_customer()).add(nothing) =~= earlier.filter(
                    is_for_a_customer(),
                ));
            }
            continue ;
        };
        let ghost date = date_keys@[i as int]->Some_0;
        let ghost found = sale_in_year(sale, lookup.row_of(date as int));
        proof {
            assert(lookup.knows(date as int, dates@, years@));
            sale_is_on_its_date(sale, dates@, lookup.row_of(date as int));
            assert(one == Multiset::singleton(found));
        }
        let customer = match customers.read(i) {
            Some(customer) if customer >= 0 => customer as u32,
            _ => {
                proof {
                    assert(!is_for_a_customer()(found));
                    assert(one.filter(is_for_a_customer()) =~= nothing);
                    assert(earlier.filter(is_for_a_customer()).add(nothing) =~= earlier.filter(
                        is_for_a_customer(),
                    ));
                }
                continue ;
            },
        };
        let entry = match paid.read(i) {
            Some(digits) => PaidEntry { customer, year, has_value: true, digits },
            None => PaidEntry { customer, year, has_value: false, digits: 0 },
        };
        let worker = (customer as u64 % worker_count as u64) as usize;
        let ghost before = parts@;
        let ghost part = parts@[worker as int]@;
        parts[worker].push(entry);
        proof {
            assert(entry_row(entry, years@) =~= found);
            assert(is_for_a_customer()(found));
            assert(one.filter(is_for_a_customer()) =~= one);
            assert(entry_rows(part.push(entry), years@) =~= entry_rows(part, years@).push(found));
            assert(rows_of(parts@[worker as int]) =~= rows_of(before[worker as int]).add(one));
            one_item_gets_more(before, parts@, worker as int, rows_of, one);
            assert(is_entry_for(entry, worker as int, worker_count as int));
            assert forall|w: int| 0 <= w < parts.len() implies are_entries_for(
                (#[trigger] parts[w])@,
                w,
                worker_count as int,
            ) by {
                assert(are_entries_for(before[w]@, w, worker_count as int));
            }
        }
    }
    assert(rows.take(rows.len() as int) =~= rows);
    Ok(parts)
}

pub struct SendSales {
    /// The batches with all dates.
    date_batches: AllSent<RecordBatch>,
    /// The two years, or `None` if the first one is NULL.
    years: Option<(i32, i32)>,
    kind: usize,
    worker_count: usize,
    /// `None` until the first batch.
    lookup: Option<YearLookup>,
    all_dates: Ghost<Rows>,
    first_year: Ghost<Value>,
    step: Ghost<Value>,
    history: Ghost<Seq<Taken<RecordBatch, SalesChunk>>>,
}

/// The two years as the plan has them.
pub open spec fn year_values(first_year: Value, step: Value) -> Seq<Value> {
    seq![first_year, year_after(first_year, step)]
}

impl SendSales {
    pub fn create(
        date_batches: AllSent<RecordBatch>,
        years: Option<(i32, i32)>,
        kind: usize,
        worker_count: usize,
        all_dates: Ghost<Rows>,
        first_year: Ghost<Value>,
        step: Ghost<Value>,
    ) -> (operator: Self)
        requires
            worker_count > 0,
            are_dates_of(date_batches@, all_dates@),
            are_years_of(years, first_year@, step@),
        ensures
            operator.invariant(),
            operator.definition() == sends_sales(
                dates_in_years(all_dates@, first_year@, step@),
                year_values(first_year@, step@),
                kind as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<RecordBatch, SalesChunk>>::empty(),
    {
        let operator = SendSales {
            date_batches,
            years,
            kind,
            worker_count,
            lookup: None,
            all_dates,
            first_year,
            step,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }

    spec fn dates(&self) -> Rows {
        dates_in_years(self.all_dates@, self.first_year@, self.step@)
    }

    spec fn own_definition(&self) -> OperatorDefinition<RecordBatch, SalesChunk> {
        sends_sales(
            self.dates(),
            year_values(self.first_year@, self.step@),
            self.kind as int,
            self.worker_count as int,
        )
    }
}

impl operator::UnarySpecImpl<RecordBatch, SalesChunk> for SendSales {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, SalesChunk> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.worker_count > 0
        &&& are_dates_of(self.date_batches@, self.all_dates@)
        &&& are_years_of(self.years, self.first_year@, self.step@)
        &&& self.lookup matches Some(lookup) ==> lookup.is_right(
            self.dates(),
            year_values(self.first_year@, self.step@),
        )
        &&& (self.own_definition().allows)(self.history@, true)
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, SalesChunk>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, SalesChunk> for SendSales {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<SalesChunk>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost worker_count = self.worker_count as int;
        let ghost dates = self.dates();
        let ghost years = year_values(self.first_year@, self.step@);
        let ghost kind = self.kind as int;
        let ghost rows = customer_sales_in(dates)(batch);
        let lookup = match self.lookup.take() {
            Some(lookup) => lookup,
            None => YearLookup::create(
                self.date_batches.as_slice(),
                self.years,
                self.all_dates,
                self.first_year,
                self.step,
            )?,
        };
        assert(are_date_rows(dates)) by {
            assert forall|date: Row| #[trigger] dates.count(date) > 0 implies super::sale_rows::is_date_row(
                date,
            ) by {
                assert(self.all_dates@.count(date) > 0);
            }
        }
        let mut parts = split_sales(&batch, &lookup, self.worker_count, Ghost(dates), Ghost(years))?;
        self.lookup = Some(lookup);
        let ghost mut sent = Seq::<SalesChunk>::empty();
        assert(rows_of_items(sent, rows_in_chunk(years)).add(
            rows_of_items(parts@, rows_in_part(years)),
        ) =~= rows);
        while let Some(part) = parts.pop()
            invariant
                worker_count == self.worker_count,
                kind == self.kind,
                parts.len() <= worker_count,
                are_parts(parts@, worker_count),
                sender.sent() == sent_before + sent,
                are_chunks_of(
                    sent,
                    rows_of_items(sent, rows_in_chunk(years)),
                    years,
                    kind,
                    worker_count,
                ),
                rows_of_items(sent, rows_in_chunk(years)).add(
                    rows_of_items(parts@, rows_in_part(years)),
                ) == rows,
            ensures
                parts.len() == 0,
            decreases parts.len(),
        {
            let ghost parts_before = parts@.push(part);
            assert(parts_before.drop_last() =~= parts@);
            assert(parts_before.last() == part);
            assert(are_parts(parts@, worker_count)) by {
                assert forall|w: int| 0 <= w < parts.len() implies are_entries_for(
                    (#[trigger] parts[w])@,
                    w,
                    worker_count,
                ) by {
                    assert(parts[w] == parts_before[w]);
                }
            }
            let ghost part_rows = rows_in_part(years)(part);
            assert(are_entries_for(part@, parts.len() as int, worker_count));
            if part.is_empty() {
                assert(entry_rows(part@, years) =~= Seq::empty());
                assert(part_rows =~= Multiset::empty());
                assert(rows_of_items(sent, rows_in_chunk(years)).add(
                    rows_of_items(parts@, rows_in_part(years)),
                ) =~= rows);
                continue ;
            }
            let chunk = SalesChunk { owner: parts.len(), kind: self.kind, entries: part };
            sender.send(chunk)?;
            proof {
                let sent_earlier = sent;
                sent = sent.push(chunk);
                assert(sent.drop_last() =~= sent_earlier);
                assert(sender.sent() =~= sent_before + sent);
                assert(rows_in_chunk(years)(chunk) == part_rows);
                assert(rows_of_items(sent, rows_in_chunk(years)).add(
                    rows_of_items(parts@, rows_in_part(years)),
                ) =~= rows);
            }
        }
        self.history = Ghost(before.history@.push(Taken { item: batch, sent }));
        proof {
            assert(rows_of_items(parts@, rows_in_part(years)) == Multiset::<Row>::empty());
            assert(rows_of_items(sent, rows_in_chunk(years)) =~= rows);
            assert(sent_between(old(sender).sent(), sender.sent()) =~= sent);
            taking_in_and_sending_goes_on(before.history@, batch, sent);
            let (taken, sent_earlier) = (items_taken(before.history@), items_sent(before.history@));
            rows_of_both(sent_earlier, sent, rows_in_chunk(years));
            assert(taken.push(batch).drop_last() =~= taken);
            assert(rows_of_items(sent_earlier + sent, rows_in_chunk(years)) =~= rows_of_items(
                taken.push(batch),
                customer_sales_in(dates),
            ));
        }
        Ok(())
    }
}

pub proof fn send_sales_is_proved()
    ensures
        is_proved::<RecordBatch, SalesChunk, SendSales>(),
{
}

} // verus!
