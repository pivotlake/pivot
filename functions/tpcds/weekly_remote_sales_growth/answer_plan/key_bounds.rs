//! The first and the last key of the dates in some batches, published so that a scan can leave
//! out the row groups that only have sales on other dates. The key of a date is its first
//! value, a whole number of 32 bits.

use super::date_bounds::{DateBounds, is_at_least_all, is_at_most_all};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Whether the first column of every batch has whole numbers of 32 bits.
pub open spec fn have_keys_first(batches: Seq<RecordBatch>) -> bool {
    forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types().len() > 0
            && batches[b].column_types()[0] == Type::Int32
}

/// Whether `range` has a first key that is at most `key` and a last one that is at least it.
spec fn has_between(range: Option<(i32, i32)>, key: int) -> bool {
    match range {
        Some((first, last)) => first <= key <= last,
        None => false,
    }
}

/// Whether `range` is `None` if no date has a key, and else has a first key that none is
/// below and a last one that none is above.
spec fn is_range_of(range: Option<(i32, i32)>, dates: Rows) -> bool {
    forall|date: Row|
        #![trigger dates.count(date)]
        dates.count(date) > 0 && date[0] is Integer ==> has_between(range, date[0]->Integer_0)
}

/// A key that no key of the dates is below, and one that none is above. If no date has a key,
/// the first is above the last, so that no sale is between them.
fn find_key_bounds(batches: &[RecordBatch], Ghost(dates): Ghost<Rows>) -> (bounds: (i32, i32))
    requires
        have_keys_first(batches@),
        rows_of_items(batches@, rows_in()) == dates,
    ensures
        is_at_most_all(dates)(Value::Integer(bounds.0 as int)),
        is_at_least_all(dates)(Value::Integer(bounds.1 as int)),
{
    broadcast use {
        vstd::multiset::group_multiset_axioms,
        vstd::seq_lib::group_to_multiset_ensures,
    };

    let mut range: Option<(i32, i32)> = None;
    assert(batches@.take(0) =~= Seq::empty());
    for b in 0..batches.len()
        invariant
            have_keys_first(batches@),
            rows_of_items(batches@, rows_in()) == dates,
            is_range_of(range, rows_of_items(batches@.take(b as int), rows_in())),
    {
        let batch = &batches[b];
        let ghost rows = batch.rows();
        let ghost earlier = rows_of_items(batches@.take(b as int), rows_in());
        proof {
            broadcast use {
                vstd::multiset::group_multiset_axioms,
                vstd::seq_lib::group_to_multiset_ensures,
            };

            assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
            assert(batches@.take(b + 1).last() == batches[b as int]);
            assert(rows.take(0) =~= Seq::empty());
            assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
        }
        let keys = batch.read_column::<i32>(0);
        let row_count = batch.count_rows();
        for i in 0..row_count
            invariant
                rows == batch.rows(),
                row_count == rows.len(),
                keys@.len() == rows.len(),
                forall|row: int|
                    0 <= row < rows.len() ==> (#[trigger] rows[row])[0] == value_or_null(keys@[row]),
                is_range_of(range, earlier.add(rows.take(i as int).to_multiset())),
        {
            let ghost row = rows[i as int];
            let ghost seen = earlier.add(rows.take(i as int).to_multiset());
            let ghost range_before = range;
            proof {
                broadcast use {
                    vstd::multiset::group_multiset_axioms,
                    vstd::seq_lib::group_to_multiset_ensures,
                };

                assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
                assert(earlier.add(rows.take(i + 1).to_multiset()) =~= seen.insert(row));
            }
            if let Some(key) = keys.read(i) {
                range = match range {
                    Some((first, last)) => Some(
                        (
                            if key < first {
                                key
                            } else {
                                first
                            },
                            if key > last {
                                key
                            } else {
                                last
                            },
                        ),
                    ),
                    None => Some((key, key)),
                };
            }
            proof {
                broadcast use vstd::multiset::group_multiset_axioms;

                let more = seen.insert(row);
                assert forall|date: Row|
                    #![trigger more.count(date)]
                    more.count(date) > 0 && date[0] is Integer implies has_between(
                    range,
                    date[0]->Integer_0,
                ) by {
                    if date != row {
                        assert(seen.count(date) > 0);
                        assert(is_range_of(range_before, seen));
                    }
                }
            }
        }
        proof {
            assert(rows.take(rows.len() as int) =~= rows);
        }
    }
    proof {
        assert(batches@.take(batches.len() as int) =~= batches@);
    }
    match range {
        Some(range) => range,
        None => (1, 0),
    }
}

/// Publishes a key that no key of the dates in `batches` is below and one that none is
/// above, so that the scan of the sales can leave out the sales before and after them.
pub fn publish_bounds_of_dates(
    batches: &[RecordBatch],
    bounds: &DateBounds,
    Ghost(dates): Ghost<Rows>,
) -> (result: Result<(), UnaryError>)
    requires
        have_keys_first(batches@),
        rows_of_items(batches@, rows_in()) == dates,
        bounds.are_of(dates),
{
    let (first, last) = find_key_bounds(batches, Ghost(dates));
    bounds.publish(first, last, Ghost(dates))
}

} // verus!
