//! Which customers a worker has, and the check that each of them has its own key and the code of
//! that key. A customer is a row that starts with its key and its code.

use super::customer_codes::{check_code, is_code_of};
use super::row_facts::rows_with_key;
use super::worker_keys::{
    MAX_PLACE_COUNT, find_place, find_worker, is_key_of, keys_of_a_worker_differ,
};
use super::year_totals::key_count;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `row` can be a customer that `worker` has checked: its key is not negative, and if it
/// is a customer of that worker, then it has the code of its key.
pub open spec fn is_checked_customer(row: Row, worker: int, worker_count: int) -> bool {
    &&& row.len() >= 2
    &&& row[0] == Value::Null || row[0] is Integer
    &&& row[0] matches Value::Integer(key) ==> {
        &&& 0 <= key < key_count()
        &&& key % worker_count == worker ==> (row[1] matches Value::Text(code) && is_code_of(
            code,
            key,
        ))
    }
}

/// Whether no customer has a negative key, and each customer of `worker` has its own key and the
/// code of that key.
pub open spec fn are_checked_customers(customers: Rows, worker: int, worker_count: int) -> bool {
    &&& are_all_checked(customers, worker, worker_count)
    &&& forall|key: int|
        is_key_of(key, worker, worker_count) ==> (#[trigger] rows_with_key(customers, 0)(key)).len()
            <= 1
}

/// The rows of a batch if it has `width` columns, and otherwise none.
pub open spec fn rows_of_width(batch: RecordBatch, width: int) -> Rows {
    if batch.column_types().len() == width {
        batch.rows().to_multiset()
    } else {
        Multiset::empty()
    }
}

/// The customers in the batches that have `width` columns.
pub open spec fn customers_of_width(width: int) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| rows_of_width(batch, width)
}

/// Whether `worker` has checked each row.
pub open spec fn are_all_checked(rows: Rows, worker: int, worker_count: int) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_checked_customer(row, worker, worker_count)
}

/// Whether the rows of every batch start with a key and a code.
pub open spec fn are_customer_batches(batches: Seq<RecordBatch>) -> bool {
    forall|b: int|
        0 <= b < batches.len() ==> {
            let types = (#[trigger] batches[b]).column_types();
            types.len() >= 2 && types[0] == Type::Int32 && types[1] == Type::Utf8
        }
}

/// Checks one customer, and returns its place if it is one of `worker`. Fails if it has a
/// negative key, or is one of the worker and does not have the code of its key, or has no place.
fn check_customer(
    key: Option<i32>,
    code: Option<&[u8]>,
    worker: usize,
    worker_count: usize,
    row: Ghost<Row>,
) -> (place: Result<Option<usize>, UnaryError>)
    requires
        worker < worker_count,
        row@.len() >= 2,
        row@[0] == value_or_null(key),
        row@[1] == value_or_null(code),
    ensures
        place matches Ok(place) ==> {
            &&& is_checked_customer(row@, worker as int, worker_count as int)
            &&& match place {
                Some(place) => {
                    &&& row@[0] matches Value::Integer(key) && is_key_of(
                        key,
                        worker as int,
                        worker_count as int,
                    ) && place == key / worker_count as int
                    &&& place < MAX_PLACE_COUNT
                },
                None => !(row@[0] matches Value::Integer(key) && is_key_of(
                    key,
                    worker as int,
                    worker_count as int,
                )),
            }
        },
{
    let Some(key) = key else {
        return Ok(None);
    };
    if key < 0 {
        return Err(create_error("a customer has a negative key"));
    }
    let key = key as u32;
    if find_worker(key, worker_count) != worker {
        return Ok(None);
    }
    let has_code = match code {
        Some(code) => check_code(code, key),
        None => false,
    };
    if !has_code {
        return Err(create_error("a customer does not have the code of its key"));
    }
    let place = find_place(key, worker_count);
    if place >= MAX_PLACE_COUNT {
        return Err(create_error("the key of a customer is too large for a worker"));
    }
    Ok(Some(place))
}

/// Whether there is one row if `is_there`, and otherwise none.
pub open spec fn has_count(rows: Rows, is_there: bool) -> bool {
    rows.len() == if is_there {
        1nat
    } else {
        0nat
    }
}

/// The customers of one worker, by their places.
pub struct KnownCustomers {
    is_known: Vec<bool>,
}

impl KnownCustomers {
    pub closed spec fn knows_at(&self, place: int) -> bool {
        0 <= place < self.is_known.len() && self.is_known[place]
    }

    /// Whether there is a customer with `key`.
    pub open spec fn knows(&self, key: int, worker_count: int) -> bool {
        self.knows_at(key / worker_count)
    }

    /// Whether these are the customers of `worker` among `customers`, each of which has its own
    /// key.
    pub open spec fn is_right(&self, customers: Rows, worker: int, worker_count: int) -> bool {
        forall|key: int|
            is_key_of(key, worker, worker_count) ==> has_count(
                rows_with_key(customers, 0)(key),
                #[trigger] self.knows(key, worker_count),
            )
    }

    pub fn find(&self, key: u32, worker_count: usize) -> (is_known: bool)
        requires
            worker_count > 0,
        ensures
            is_known == self.knows(key as int, worker_count as int),
    {
        let place = find_place(key, worker_count);
        place < self.is_known.len() && self.is_known[place]
    }

    /// One more customer that is not one of the worker changes nothing.
    proof fn other_customer_is_not_known(&self, customers: Rows, row: Row, worker: int, worker_count: int)
        requires
            self.is_right(customers, worker, worker_count),
            !(row[0] matches Value::Integer(key) && is_key_of(key, worker, worker_count)),
        ensures
            self.is_right(customers.insert(row), worker, worker_count),
    {
        let more = customers.insert(row);
        assert forall|key: int| is_key_of(key, worker, worker_count) implies has_count(
            rows_with_key(more, 0)(key),
            #[trigger] self.knows(key, worker_count),
        ) by {
            assert(rows_with_key(more, 0)(key) =~= rows_with_key(customers, 0)(key));
        }
    }

    /// Checks the customers in the batches that have `width` columns, and finds those of
    /// `worker`. Fails if a customer has a negative key, if one of the worker does not have the
    /// code of its key, or has the key of another, or has no place.
    pub fn check(batches: &[RecordBatch], width: usize, worker: usize, worker_count: usize) -> (known:
        Result<Self, UnaryError>)
        requires
            are_customer_batches(batches@),
            worker < worker_count,
        ensures
            known matches Ok(known) ==> {
                let customers = rows_of_items(batches@, customers_of_width(width as int));
                &&& known.is_right(customers, worker as int, worker_count as int)
                &&& are_checked_customers(customers, worker as int, worker_count as int)
            },
    {
        let ghost rows_of = customers_of_width(width as int);
        let ghost nothing = Multiset::<Row>::empty();
        let ghost owner = worker as int;
        let ghost count = worker_count as int;
        let mut known = KnownCustomers { is_known: Vec::new() };
        assert(known.is_right(nothing, owner, count)) by {
            assert forall|key: int| is_key_of(key, owner, count) implies has_count(
                rows_with_key(nothing, 0)(key),
                #[trigger] known.knows(key, count),
            ) by {
                assert(rows_with_key(nothing, 0)(key) =~= nothing);
            }
        }
        assert(batches@.take(0) =~= Seq::empty());
        for b in 0..batches.len()
            invariant
                are_customer_batches(batches@),
                worker < worker_count,
                owner == worker,
                count == worker_count,
                rows_of == customers_of_width(width as int),
                nothing == Multiset::<Row>::empty(),
                known.is_right(rows_of_items(batches@.take(b as int), rows_of), owner, count),
                are_all_checked(rows_of_items(batches@.take(b as int), rows_of), owner, count),
        {
            let batch = &batches[b];
            let ghost earlier = rows_of_items(batches@.take(b as int), rows_of);
            proof {
                assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
                assert(batches@.take(b + 1).last() == batches[b as int]);
                assert(rows_of_items(batches@.take(b + 1), rows_of) =~= earlier.add(
                    rows_of(*batch),
                ));
            }
            if batch.num_columns() != width {
                assert(rows_of(*batch) == nothing);
                assert(earlier.add(nothing) =~= earlier);
                continue ;
            }
            let ghost rows = batch.rows();
            proof {
                batch.values_have_their_types();
                assert(rows.take(0) =~= Seq::empty());
                assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
            }
            let keys = batch.read_column::<i32>(0);
            let codes = batch.read_column::<&[u8]>(1);
            let row_count = batch.count_rows();
            for i in 0..row_count
                invariant
                    worker < worker_count,
                    owner == worker,
                    count == worker_count,
                    rows == batch.rows(),
                    row_count == rows.len(),
                    keys@.len() == rows.len(),
                    codes@.len() == rows.len(),
                    forall|row: int|
                        0 <= row < rows.len() ==> {
                            &&& (#[trigger] rows[row]).len() >= 2
                            &&& rows[row][0] == value_or_null(keys@[row])
                            &&& rows[row][1] == value_or_null(codes@[row])
                        },
                    known.is_right(earlier.add(rows.take(i as int).to_multiset()), owner, count),
                    are_all_checked(earlier.add(rows.take(i as int).to_multiset()), owner, count),
            {
                let ghost row = rows[i as int];
                let ghost seen = earlier.add(rows.take(i as int).to_multiset());
                let ghost more = earlier.add(rows.take(i + 1).to_multiset());
                proof {
                    assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
                    assert(more =~= seen.insert(row));
                }
                let place = check_customer(
                    keys.read(i),
                    codes.read(i),
                    worker,
                    worker_count,
                    Ghost(row),
                )?;
                proof {
                    assert forall|other: Row| #[trigger] more.count(other) > 0 implies is_checked_customer(
                        other,
                        owner,
                        count,
                    ) by {
                        if other != row {
                            assert(seen.count(other) > 0);
                        }
                    }
                }
                match place {
                    None => {
                        proof {
                            known.other_customer_is_not_known(seen, row, owner, count);
                        }
                    },
                    Some(place) => {
                        let ghost key = row[0]->Integer_0;
                        let ghost before = known;
                        while known.is_known.len() <= place
                            invariant
                                known.is_known.len() >= before.is_known.len(),
                                forall|j: int|
                                    0 <= j < before.is_known.len() ==> known.is_known[j]
                                        == before.is_known[j],
                                forall|j: int|
                                    before.is_known.len() <= j < known.is_known.len()
                                        ==> !known.is_known[j],
                            decreases place + 1 - known.is_known.len(),
                        {
                            known.is_known.push(false);
                        }
                        if known.is_known[place] {
                            return Err(create_error("two customers have the same key"));
                        }
                        known.is_known[place] = true;
                        proof {
                            assert forall|other: int| is_key_of(other, owner, count) implies has_count(
                                rows_with_key(more, 0)(other),
                                #[trigger] known.knows(other, count),
                            ) by {
                                let with_key = rows_with_key(seen, 0)(other);
                                assert(has_count(with_key, before.knows(other, count)));
                                if other == key {
                                    assert(rows_with_key(more, 0)(other) =~= with_key.insert(row));
                                } else {
                                    if other / count == place {
                                        keys_of_a_worker_differ(other, key, count);
                                    }
                                    assert(rows_with_key(more, 0)(other) =~= with_key);
                                }
                            }
                        }
                    },
                }
            }
            proof {
                assert(rows.take(rows.len() as int) =~= rows);
                assert(rows_of(*batch) == rows.to_multiset());
            }
        }
        proof {
            assert(batches@.take(batches.len() as int) =~= batches@);
            let customers = rows_of_items(batches@, rows_of);
            assert forall|key: int| is_key_of(key, owner, count) implies (#[trigger] rows_with_key(
                customers,
                0,
            )(key)).len() <= 1 by {
                assert(has_count(rows_with_key(customers, 0)(key), known.knows(key, count)));
            }
        }
        Ok(known)
    }
}

} // verus!
