//! What one kind of sale comes to for each customer of a worker, in each of the two years.

use super::float_sums::{add_sums, sums_of_both, total_value};
use super::possible_totals::is_float_sum;
use super::sales_chunks::{
    HalfEntry, are_entries_for, entry_has_a_right_total, entry_rows, is_entry_for, is_entry_of,
    rows_of_entries, sales_add_up,
};
use super::worker_keys::{MAX_PLACE_COUNT, find_place, is_key_of, keys_of_a_worker_differ};
use super::year_totals::{YearTotal, is_right_total, sales_of};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::expression::Expression;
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
    /// False if the half amount is NULL for every sale.
    pub has_value: bool,
    /// The half amounts added up, if one of them is not NULL.
    pub total: f64,
}

pub open spec fn no_sum() -> YearSum {
    YearSum { has_sales: false, has_value: false, total: 0.0 }
}

/// The total as the plan has it.
pub open spec fn total_of_sum(year_sum: YearSum) -> YearTotal {
    YearTotal {
        has_sales: year_sum.has_sales,
        total: total_value(year_sum.has_value, year_sum.total),
    }
}

/// Whether `year_sum` is a right total of `sales`.
pub open spec fn is_sum_of_sales(year_sum: YearSum, sales: Rows) -> bool {
    is_right_total(total_of_sum(year_sum), sales)
}

/// The sums of one worker, by the place of the customer and the year.
pub struct YearSums {
    sums: Vec<YearSum>,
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

    /// Whether the sums are right ones for `sales`, for every customer of `worker`.
    pub open spec fn is_right(
        &self,
        sales: Rows,
        years: Seq<Value>,
        worker: int,
        worker_count: int,
    ) -> bool {
        forall|key: int, year: int|
            is_key_of(key, worker, worker_count) && 0 <= year < 2 ==> is_sum_of_sales(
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
                is_key_of(key, worker@, worker_count@) && 0 <= year < 2 implies is_sum_of_sales(
                #[trigger] sums.sum_of(key, year, worker_count@),
                sales_of(nothing, key, years@[year]),
            ) by {
                assert(sales_of(nothing, key, years@[year]) =~= nothing);
            }
        }
        sums
    }

    /// Adds what some sales to one customer in one year come to. Fails if the customer has no
    /// place.
    pub fn add(
        &mut self,
        entry: HalfEntry,
        Ghost(halves): Ghost<Seq<Option<f64>>>,
        worker_count: usize,
        sales: Ghost<Rows>,
        years: Ghost<Seq<Value>>,
        worker: Ghost<int>,
    ) -> (result: Result<(), UnaryError>)
        requires
            worker_count > 0,
            old(self).is_right(sales@, years@, worker@, worker_count as int),
            is_entry_for(entry, worker@, worker_count as int),
            is_entry_of(entry, halves),
            years@.len() == 2,
            years@[0] != years@[1],
        ensures
            result is Ok ==> final(self).is_right(
                sales@.add(entry_rows(entry, halves, years@)),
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
            self.sums.push(YearSum { has_sales: false, has_value: false, total: 0.0 });
        }
        let earlier = self.sums[i];
        let (has_value, total) = add_sums(
            earlier.has_value,
            earlier.total,
            entry.has_value,
            entry.total,
        );
        let ghost grown = *self;
        self.sums[i] = YearSum { has_sales: true, has_value, total };
        proof {
            let argument = Expression::Column(1);
            let customer = entry.customer as int;
            let added = entry_rows(entry, halves, years@);
            let more = sales@.add(added);
            sales_add_up(customer, years@[entry.year as int], halves);
            entry_has_a_right_total(entry, halves, years@);
            assert forall|key: int, year: int|
                is_key_of(key, worker@, worker_count as int) && 0 <= year < 2 implies is_sum_of_sales(
                #[trigger] self.sum_of(key, year, worker_count as int),
                sales_of(more, key, years@[year]),
            ) by {
                let of_key = sales_of(sales@, key, years@[year]);
                assert(is_sum_of_sales(before.sum_of(key, year, worker_count as int), of_key));
                assert(grown.sum_at(key / worker_count as int, year) == before.sum_at(
                    key / worker_count as int,
                    year,
                ));
                if key == customer && year == entry.year {
                    assert(sales_of(more, key, years@[year]) =~= of_key.add(added));
                    sums_of_both(
                        argument,
                        of_key,
                        added,
                        total_value(earlier.has_value, earlier.total),
                        total_value(entry.has_value, entry.total),
                    );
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
        entries: &Vec<HalfEntry>,
        Ghost(halves): Ghost<Seq<Seq<Option<f64>>>>,
        worker_count: usize,
        sales: Ghost<Rows>,
        years: Ghost<Seq<Value>>,
        worker: Ghost<int>,
    ) -> (result: Result<(), UnaryError>)
        requires
            worker_count > 0,
            old(self).is_right(sales@, years@, worker@, worker_count as int),
            are_entries_for(entries@, halves, worker@, worker_count as int),
            years@.len() == 2,
            years@[0] != years@[1],
        ensures
            result is Ok ==> final(self).is_right(
                sales@.add(rows_of_entries(entries@, halves, years@)),
                years@,
                worker@,
                worker_count as int,
            ),
    {
        let ghost nothing = Multiset::<Row>::empty();
        proof {
            assert(rows_of_entries(entries@.take(0), halves.take(0), years@) =~= nothing);
            assert(sales@.add(nothing) =~= sales@);
        }
        for i in 0..entries.len()
            invariant
                worker_count > 0,
                are_entries_for(entries@, halves, worker@, worker_count as int),
                years@.len() == 2,
                years@[0] != years@[1],
                self.is_right(
                    sales@.add(
                        rows_of_entries(entries@.take(i as int), halves.take(i as int), years@),
                    ),
                    years@,
                    worker@,
                    worker_count as int,
                ),
        {
            let ghost earlier = rows_of_entries(
                entries@.take(i as int),
                halves.take(i as int),
                years@,
            );
            let ghost one = entry_rows(entries@[i as int], halves[i as int], years@);
            proof {
                assert(entries@.take(i + 1).drop_last() =~= entries@.take(i as int));
                assert(halves.take(i + 1).drop_last() =~= halves.take(i as int));
                assert(rows_of_entries(entries@.take(i + 1), halves.take(i + 1), years@)
                    == earlier.add(one));
                assert(sales@.add(earlier.add(one)) =~= sales@.add(earlier).add(one));
            }
            self.add(
                entries[i],
                Ghost(halves[i as int]),
                worker_count,
                Ghost(sales@.add(earlier)),
                years,
                worker,
            )?;
        }
        proof {
            assert(entries@.take(entries@.len() as int) =~= entries@);
            assert(halves.take(entries@.len() as int) =~= halves);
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
            YearSum { has_sales: false, has_value: false, total: 0.0 }
        }
    }
}

} // verus!
