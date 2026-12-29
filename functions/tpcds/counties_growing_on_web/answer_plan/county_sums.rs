//! What one kind of sale comes to for each county that a worker knows, in each of the three
//! quarters. A worker gives numbers to the counties of its addresses.

use super::row_facts::values_of_both;
use super::sale_rows::Quarters;
use super::sales_chunks::{PriceEntry, entry_rows, is_entry_of, sales_add_up};
use sql_semantics::facts::aggregated_values::sums_add_up;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::aggregate::{has_values, sum};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::value::{Row, Rows, Value};
use dispatch::UnaryError;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the sales of one kind to the addresses of one county in one quarter come to.
#[derive(Clone, Copy)]
pub struct QuarterSum {
    /// False if there are no sales.
    pub has_sales: bool,
    /// False if the price is NULL for every sale.
    pub has_value: bool,
    /// The prices in all, in hundredths.
    pub digits: i64,
}

pub open spec fn no_sum() -> QuarterSum {
    QuarterSum { has_sales: false, has_value: false, digits: 0 }
}

/// Whether `quarter_sum` is what `sales` come to. The price is the second value of a sale.
pub open spec fn is_sum_of(quarter_sum: QuarterSum, sales: Rows) -> bool {
    &&& quarter_sum.has_sales == (sales.len() > 0)
    &&& quarter_sum.has_value == has_values(Expression::Column(1), sales)
    &&& quarter_sum.digits == sum(Expression::Column(1), sales)
}

/// No sales come to nothing.
pub proof fn no_sales_have_no_sum()
    ensures
        is_sum_of(no_sum(), Multiset::empty()),
{
    assert(sum(Expression::Column(1), Multiset::<Row>::empty()) == 0);
}

/// What two bags of sales come to together. Fails if that is too large.
pub fn add_sums(first: QuarterSum, second: QuarterSum, sales: Ghost<Rows>, more: Ghost<Rows>) -> (both:
    Result<QuarterSum, UnaryError>)
    requires
        is_sum_of(first, sales@),
        is_sum_of(second, more@),
    ensures
        both matches Ok(both) ==> is_sum_of(both, sales@.add(more@)),
{
    let Some(digits) = first.digits.checked_add(second.digits) else {
        return Err(create_error("the sales of a county in a quarter come to too much"));
    };
    proof {
        sums_add_up(Expression::Column(1), sales@, more@);
        values_of_both(Expression::Column(1), sales@, more@);
    }
    Ok(
        QuarterSum {
            has_sales: first.has_sales || second.has_sales,
            has_value: first.has_value || second.has_value,
            digits,
        },
    )
}

/// The sales in one quarter to the addresses of the county with `number`, where `number_of` has
/// the number of the county of each address that has one.
pub open spec fn sales_of_group(
    sales: Rows,
    number_of: spec_fn(int) -> Option<int>,
    number: int,
    quarter: Value,
) -> Rows {
    sales.filter(
        |sale: Row|
            sale[0] is Integer && number_of(sale[0]->Integer_0) == Some(number) && sale[2]
                == quarter,
    )
}

/// The sums of one worker for one kind of sale, by the number of the county and the quarter.
pub struct CountySums {
    sums: Vec<QuarterSum>,
}

impl CountySums {
    pub closed spec fn sum_at(&self, number: int, quarter: int) -> QuarterSum {
        let i = number * 3 + quarter;
        if 0 <= i < self.sums.len() {
            self.sums[i]
        } else {
            no_sum()
        }
    }

    /// Whether the sums are those of `sales`, for every county and each of the three quarters.
    pub open spec fn is_right(
        &self,
        sales: Rows,
        quarters: Seq<Value>,
        number_of: spec_fn(int) -> Option<int>,
    ) -> bool {
        forall|number: int, quarter: int|
            0 <= number && 0 <= quarter < 3 ==> is_sum_of(
                #[trigger] self.sum_at(number, quarter),
                sales_of_group(sales, number_of, number, quarters[quarter]),
            )
    }

    /// The sums of no sales.
    pub fn new(quarters: Ghost<Seq<Value>>, number_of: Ghost<spec_fn(int) -> Option<int>>) -> (sums:
        Self)
        ensures
            sums.is_right(Multiset::empty(), quarters@, number_of@),
    {
        let sums = CountySums { sums: Vec::new() };
        proof {
            let nothing = Multiset::<Row>::empty();
            assert forall|number: int, quarter: int| 0 <= number && 0 <= quarter < 3 implies is_sum_of(
                #[trigger] sums.sum_at(number, quarter),
                sales_of_group(nothing, number_of@, number, quarters@[quarter]),
            ) by {
                assert(sales_of_group(nothing, number_of@, number, quarters@[quarter]) =~= nothing);
                no_sales_have_no_sum();
            }
        }
        sums
    }

    /// Adds what some sales to one address in one quarter come to, to the county of the address.
    /// `number` is the number of that county, or `None` if the address has no county. Fails if
    /// the sum is too large.
    #[inline(always)]
    pub fn add(
        &mut self,
        entry: PriceEntry,
        Ghost(prices): Ghost<Seq<Option<i64>>>,
        number: Option<u32>,
        sales: Ghost<Rows>,
        quarters: Ghost<Quarters>,
        number_of: Ghost<spec_fn(int) -> Option<int>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(sales@, quarters@.values, number_of@),
            entry.quarter < 3,
            is_entry_of(entry, prices),
            quarters@.values[0] != quarters@.values[1],
            quarters@.values[0] != quarters@.values[2],
            quarters@.values[1] != quarters@.values[2],
            number_of@(entry.address as int) == match number {
                Some(number) => Some(number as int),
                None => None::<int>,
            },
        ensures
            result is Ok ==> final(self).is_right(
                sales@.add(entry_rows(entry, prices, quarters@)),
                quarters@.values,
                number_of@,
            ),
    {
        let ghost before = *self;
        let ghost address = entry.address as int;
        let ghost added = entry_rows(entry, prices, quarters@);
        let ghost more = sales@.add(added);
        let ghost values = quarters@.values;
        proof {
            sales_add_up(address, values[entry.quarter as int], quarters@.year, prices);
        }
        let Some(number) = number else {
            proof {
                assert forall|other: int, quarter: int| 0 <= other && 0 <= quarter < 3 implies is_sum_of(
                    #[trigger] self.sum_at(other, quarter),
                    sales_of_group(more, number_of@, other, values[quarter]),
                ) by {
                    let of_group = sales_of_group(sales@, number_of@, other, values[quarter]);
                    assert(is_sum_of(before.sum_at(other, quarter), of_group));
                    assert(sales_of_group(more, number_of@, other, values[quarter]) =~= of_group);
                }
            }
            return Ok(());
        };
        let i = number as usize * 3 + entry.quarter as usize;
        while self.sums.len() <= i
            invariant
                self.sums.len() >= before.sums.len(),
                forall|j: int| 0 <= j < before.sums.len() ==> self.sums[j] == before.sums[j],
                forall|j: int| before.sums.len() <= j < self.sums.len() ==> self.sums[j] == no_sum(),
            decreases i + 1 - self.sums.len(),
        {
            self.sums.push(QuarterSum { has_sales: false, has_value: false, digits: 0 });
        }
        let earlier = self.sums[i];
        let Some(digits) = earlier.digits.checked_add(entry.digits) else {
            return Err(create_error("the sales of a county in a quarter come to too much"));
        };
        let ghost grown = *self;
        self.sums[i] = QuarterSum {
            has_sales: true,
            has_value: earlier.has_value || entry.has_value,
            digits,
        };
        proof {
            let argument = Expression::Column(1);
            assert forall|other: int, quarter: int| 0 <= other && 0 <= quarter < 3 implies is_sum_of(
                #[trigger] self.sum_at(other, quarter),
                sales_of_group(more, number_of@, other, values[quarter]),
            ) by {
                let of_group = sales_of_group(sales@, number_of@, other, values[quarter]);
                assert(is_sum_of(before.sum_at(other, quarter), of_group));
                assert(grown.sum_at(other, quarter) == before.sum_at(other, quarter));
                if other == number && quarter == entry.quarter {
                    assert(sales_of_group(more, number_of@, other, values[quarter]) =~= of_group.add(
                        added,
                    ));
                    sums_add_up(argument, of_group, added);
                    values_of_both(argument, of_group, added);
                } else {
                    assert(other * 3 + quarter != i);
                    assert(sales_of_group(more, number_of@, other, values[quarter]) =~= of_group);
                }
            }
        }
        Ok(())
    }

    /// What the worker has for the county with `number` and one of the three quarters.
    pub fn find(&self, number: usize, quarter: usize) -> (quarter_sum: QuarterSum)
        requires
            number <= u32::MAX,
            quarter < 3,
        ensures
            quarter_sum == self.sum_at(number as int, quarter as int),
    {
        let i = number * 3 + quarter;
        if i < self.sums.len() {
            self.sums[i]
        } else {
            QuarterSum { has_sales: false, has_value: false, digits: 0 }
        }
    }
}

} // verus!
