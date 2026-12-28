//! Adds up floats in an order that lets the processor add several at once. SQL allows any order.

use crate::examples::many_at_once::processor::FourSums;
#[cfg(verus_only)]
use crate::sql::aggregate::Additions;
use crate::sql::float::add_floats;
#[cfg(verus_only)]
use crate::sql::float::float_sum;
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// The values as `sum` sees them, each as often as it is there.
pub open spec fn floats_in(values: Seq<f64>) -> Multiset<Value> {
    values.map_values(|value: f64| Value::Float(value)).to_multiset()
}

/// Whether `sum` is a way to add up `floats`.
pub open spec fn is_sum_of(sum: f64, floats: Multiset<Value>) -> bool {
    exists|additions: Additions| #[trigger]
        additions.floats() == floats && additions.result() == sum
}

pub fn sum_floats(values: &[f64]) -> (sum: f64)
    ensures
        is_sum_of(sum, floats_in(values@)),
{
    let count = values.len();
    let mut sums = FourSums::zero();
    let mut row: usize = 0;
    let ghost mut ways = Seq::new(4, |i: int| Additions::Zero);
    proof {
        assert(values@.take(0).map_values(|value: f64| Value::Float(value)) =~= seq![]);
        Seq::<Value>::empty().to_multiset_ensures();
        assert(floats_of_ways(ways) =~= floats_in(values@.take(0)));
    }
    while count - row >= 4
        invariant
            row <= count == values.len(),
            ways.len() == 4,
            forall|i: int| 0 <= i < 4 ==> (#[trigger] ways[i]).result() == sums.sum(i),
            floats_of_ways(ways) =~= floats_in(values@.take(row as int)),
        decreases count - row,
    {
        let ghost earlier = ways;
        sums = sums.add(values, row);
        proof {
            ways = Seq::new(4, |i: int| add_float(earlier[i], values[row + i]));
            let start = row as int;
            assert forall|i: int| 0 <= i < 4 implies {
                &&& (#[trigger] ways[i]).result() == sums.sum(i)
                &&& ways[i].floats() =~= earlier[i].floats().insert(Value::Float(values[row + i]))
            } by {
                add_float_adds_it(earlier[i], values[row + i]);
            }
            one_more_float(values@, start);
            one_more_float(values@, start + 1);
            one_more_float(values@, start + 2);
            one_more_float(values@, start + 3);
        }
        row += 4;
    }
    let four = sums.to_array();
    let mut sum = add_floats(add_floats(four[0], four[1]), add_floats(four[2], four[3]));
    let ghost mut way = add_ways(add_ways(ways[0], ways[1]), add_ways(ways[2], ways[3]));
    proof {
        add_ways_adds_both(ways[0], ways[1]);
        add_ways_adds_both(ways[2], ways[3]);
        add_ways_adds_both(add_ways(ways[0], ways[1]), add_ways(ways[2], ways[3]));
        assert(way.floats() =~= floats_of_ways(ways));
    }
    while row < count
        invariant
            row <= count == values.len(),
            way.result() == sum,
            way.floats() =~= floats_in(values@.take(row as int)),
        decreases count - row,
    {
        sum = add_floats(sum, values[row]);
        proof {
            add_float_adds_it(way, values[row as int]);
            way = add_float(way, values[row as int]);
            one_more_float(values@, row as int);
        }
        row += 1;
    }
    assert(values@.take(count as int) =~= values@);
    sum
}

spec fn add_ways(left: Additions, right: Additions) -> Additions {
    Additions::Add(Box::new(left), Box::new(right))
}

spec fn add_float(way: Additions, value: f64) -> Additions {
    add_ways(way, Additions::Float(value))
}

proof fn add_ways_adds_both(left: Additions, right: Additions)
    ensures
        add_ways(left, right).result() == float_sum(left.result(), right.result()),
        add_ways(left, right).floats() == left.floats().add(right.floats()),
{
}

proof fn add_float_adds_it(way: Additions, value: f64)
    ensures
        add_float(way, value).result() == float_sum(way.result(), value),
        add_float(way, value).floats() =~= way.floats().insert(Value::Float(value)),
{
    add_ways_adds_both(way, Additions::Float(value));
    assert(Additions::Float(value).result() == value);
    assert(Additions::Float(value).floats() == Multiset::singleton(Value::Float(value)));
}

spec fn floats_of_ways(ways: Seq<Additions>) -> Multiset<Value> {
    ways[0].floats().add(ways[1].floats()).add(ways[2].floats()).add(ways[3].floats())
}

proof fn one_more_float(values: Seq<f64>, count: int)
    requires
        0 <= count < values.len(),
    ensures
        floats_in(values.take(count + 1)) =~= floats_in(values.take(count)).insert(
            Value::Float(values[count]),
        ),
{
    let as_value = |value: f64| Value::Float(value);
    let earlier = values.take(count).map_values(as_value);
    assert(values.take(count + 1).map_values(as_value) =~= earlier.push(as_value(values[count])));
    earlier.to_multiset_ensures();
}

} // verus!
