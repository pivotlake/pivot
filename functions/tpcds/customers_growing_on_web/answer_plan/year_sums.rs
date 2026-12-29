//! What one kind of sale comes to for each customer of a worker, in each of the two years.

use super::sales_chunks::{
    PaidEntry, SalePrices, are_entries_for, entry_rows, is_entry_for, is_entry_of,
    rows_of_entries, sales_add_up,
};
use super::worker_keys::{MAX_PLACE_COUNT, find_place, is_key_of, keys_of_a_worker_differ};
use super::year_totals::{net_price, sales_of};
use sql_semantics::facts::aggregated_values::sums_add_up;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::aggregate::{has_values, sum};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use dispatch::UnaryError;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the sales to one customer in one year come to.
#[derive(Clone, Copy)]
pub struct YearSum {
    /// False if there are no sales.
    pub has_sales: bool,
    /// False if the list price or the discount is NULL for every sale.
    pub has_value: bool,
    /// The list prices less the discounts in all, in hundredths.
    pub digits: i64,
}

pub open spec fn no_sum() -> YearSum {
    YearSum { has_sales: false, has_value: false, digits: 0 }
}

/// Whether `year_sum` is what `sales` come to.
pub open spec fn is_sum_of(year_sum: YearSum, sales: Rows) -> bool {
    &&& year_sum.has_sales == (sales.len() > 0)
    &&& year_sum.has_value == has_values(net_price(), sales)
    &&& year_sum.digits == sum(net_price(), sales)
}

/// The sums of one worker, by the place of the customer and the year.
pub struct YearSums {
    sums: Vec<YearSum>,
}

/// Two groups have a value if one of them has.
proof fn values_of_both(argument: Expression, first: Rows, second: Rows)
    ensures
        has_values(argument, first.add(second)) == (has_values(argument, first) || has_values(
            argument,
            second,
        )),
{
    let both = first.add(second);
    if has_values(argument, first) {
        let row = choose|row: Row| #[trigger]
            first.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(both.count(row) > 0);
    }
    if has_values(argument, second) {
        let row = choose|row: Row| #[trigger]
            second.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(both.count(row) > 0);
    }
    if has_values(argument, both) {
        let row = choose|row: Row| #[trigger]
            both.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(first.count(row) > 0 || second.count(row) > 0);
    }
}

impl YearSums {
    pub closed spec fn sum_at(&self, place: int, year: int) -> YearSum {
        let i = place * 2 + year;
        if 0 <= i < self.sums.len() {
            self.sums[i]
        } else {
            no_sum()
        }
    }

    /// What the worker has for the customer with `key` and one of the two years.
    pub open spec fn sum_of(&self, key: int, year: int, worker_count: int) -> YearSum {
        self.sum_at(key / worker_count, year)
    }

    /// Whether the sums are those of `sales`, for every customer of `worker`.
    pub open spec fn is_right(
        &self,
        sales: Rows,
        years: Seq<Value>,
        worker: int,
        worker_count: int,
    ) -> bool {
        forall|key: int, year: int|
            is_key_of(key, worker, worker_count) && 0 <= year < 2 ==> is_sum_of(
                #[trigger] self.sum_of(key, year, worker_count),
                sales_of(sales, key, years[year]),
            )
    }

    /// The sums of no sales.
    pub fn new(years: Ghost<Seq<Value>>, worker: Ghost<int>, worker_count: Ghost<int>) -> (sums:
        Self)
        ensures
            sums.is_right(Multiset::empty(), years@, worker@, worker_count@),
    {
        let sums = YearSums { sums: Vec::new() };
        proof {
            let nothing = Multiset::<Row>::empty();
            assert forall|key: int, year: int|
                is_key_of(key, worker@, worker_count@) && 0 <= year < 2 implies is_sum_of(
                #[trigger] sums.sum_of(key, year, worker_count@),
                sales_of(nothing, key, years@[year]),
            ) by {
                assert(sales_of(nothing, key, years@[year]) =~= nothing);
                assert(sum(net_price(), nothing) == 0);
            }
        }
        sums
    }

    /// Adds what some sales to one customer in one year come to. Fails if the customer has no
    /// place, or the sum is too large.
    pub fn add(
        &mut self,
        entry: PaidEntry,
        Ghost(paid): Ghost<Seq<SalePrices>>,
        worker_count: usize,
        sales: Ghost<Rows>,
        years: Ghost<Seq<Value>>,
        worker: Ghost<int>,
    ) -> (result: Result<(), UnaryError>)
        requires
            worker_count > 0,
            old(self).is_right(sales@, years@, worker@, worker_count as int),
            is_entry_for(entry, worker@, worker_count as int),
            is_entry_of(entry, paid),
            years@.len() == 2,
            years@[0] != years@[1],
        ensures
            result is Ok ==> final(self).is_right(
                sales@.add(entry_rows(entry, paid, years@)),
                years@,
                worker@,
                worker_count as int,
            ),
    {
        let ghost before = *self;
        let place = find_place(entry.customer, worker_count);
        if place >= MAX_PLACE_COUNT {
            return Err(create_error("the key of a customer is too large for the sums of a worker"));
        }
        let i = place * 2 + entry.year as usize;
        while self.sums.len() <= i
            invariant
                self.sums.len() >= before.sums.len(),
                forall|j: int| 0 <= j < before.sums.len() ==> self.sums[j] == before.sums[j],
                forall|j: int| before.sums.len() <= j < self.sums.len() ==> self.sums[j] == no_sum(),
            decreases i + 1 - self.sums.len(),
        {
            self.sums.push(YearSum { has_sales: false, has_value: false, digits: 0 });
        }
        let earlier = self.sums[i];
        let Some(digits) = earlier.digits.checked_add(entry.digits) else {
            return Err(create_error("the total of a customer in a year is too large"));
        };
        let ghost grown = *self;
        self.sums[i] = YearSum {
            has_sales: true,
            has_value: earlier.has_value || entry.has_value,
            digits,
        };
        proof {
            let argument = net_price();
            let customer = entry.customer as int;
            let added = entry_rows(entry, paid, years@);
            let more = sales@.add(added);
            sales_add_up(customer, years@[entry.year as int], paid);
            assert forall|key: int, year: int|
                is_key_of(key, worker@, worker_count as int) && 0 <= year < 2 implies is_sum_of(
                #[trigger] self.sum_of(key, year, worker_count as int),
                sales_of(more, key, years@[year]),
            ) by {
                let of_key = sales_of(sales@, key, years@[year]);
                assert(is_sum_of(before.sum_of(key, year, worker_count as int), of_key));
                assert(grown.sum_at(key / worker_count as int, year) == before.sum_at(
                    key / worker_count as int,
                    year,
                ));
                if key == customer && year == entry.year {
                    assert(sales_of(more, key, years@[year]) =~= of_key.add(added));
                    sums_add_up(argument, of_key, added);
                    values_of_both(argument, of_key, added);
                } else {
                    if key != customer {
                        if key / worker_count as int == place {
                            keys_of_a_worker_differ(key, customer, worker_count as int);
                        }
                    }
                    assert(sales_of(more, key, years@[year]) =~= of_key);
                }
            }
        }
        Ok(())
    }

    /// Adds entries. Fails as `add` does.
    pub fn add_all(
        &mut self,
        entries: &Vec<PaidEntry>,
        Ghost(paid): Ghost<Seq<Seq<SalePrices>>>,
        worker_count: usize,
        sales: Ghost<Rows>,
        years: Ghost<Seq<Value>>,
        worker: Ghost<int>,
    ) -> (result: Result<(), UnaryError>)
        requires
            worker_count > 0,
            old(self).is_right(sales@, years@, worker@, worker_count as int),
            are_entries_for(entries@, paid, worker@, worker_count as int),
            years@.len() == 2,
            years@[0] != years@[1],
        ensures
            result is Ok ==> final(self).is_right(
                sales@.add(rows_of_entries(entries@, paid, years@)),
                years@,
                worker@,
                worker_count as int,
            ),
    {
        let ghost nothing = Multiset::<Row>::empty();
        proof {
            assert(rows_of_entries(entries@.take(0), paid.take(0), years@) =~= nothing);
            assert(sales@.add(nothing) =~= sales@);
        }
        for i in 0..entries.len()
            invariant
                worker_count > 0,
                are_entries_for(entries@, paid, worker@, worker_count as int),
                years@.len() == 2,
                years@[0] != years@[1],
                self.is_right(
                    sales@.add(
                        rows_of_entries(entries@.take(i as int), paid.take(i as int), years@),
                    ),
                    years@,
                    worker@,
                    worker_count as int,
                ),
        {
            let ghost earlier = rows_of_entries(entries@.take(i as int), paid.take(i as int), years@);
            let ghost one = entry_rows(entries@[i as int], paid[i as int], years@);
            proof {
                assert(entries@.take(i + 1).drop_last() =~= entries@.take(i as int));
                assert(paid.take(i + 1).drop_last() =~= paid.take(i as int));
                assert(rows_of_entries(entries@.take(i + 1), paid.take(i + 1), years@)
                    == earlier.add(one));
                assert(sales@.add(earlier.add(one)) =~= sales@.add(earlier).add(one));
            }
            self.add(
                entries[i],
                Ghost(paid[i as int]),
                worker_count,
                Ghost(sales@.add(earlier)),
                years,
                worker,
            )?;
        }
        proof {
            assert(entries@.take(entries@.len() as int) =~= entries@);
            assert(paid.take(entries@.len() as int) =~= paid);
        }
        Ok(())
    }

    /// What the worker has for the customer with `key` and one of the two years.
    pub fn find(&self, key: u32, year: u8, worker_count: usize) -> (year_sum: YearSum)
        requires
            worker_count > 0,
            year < 2,
        ensures
            year_sum == self.sum_of(key as int, year as int, worker_count as int),
    {
        let place = find_place(key, worker_count);
        let i = place * 2 + year as usize;
        if i < self.sums.len() {
            self.sums[i]
        } else {
            YearSum { has_sales: false, has_value: false, digits: 0 }
        }
    }
}

} // verus!
