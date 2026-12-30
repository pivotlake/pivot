//! The county of each address that a worker has, as a number that the worker gives to the name of
//! the county, and the check that each of these addresses has its own key. An address is a row
//! with its key and the name of its county.

use super::county_groups::lives_in;
use super::county_names::{CountyNames, MAX_NAME_COUNT, are_different_names, bytes_of_names};
use super::row_facts::rows_with_key;
use super::sales_chunks::key_count;
use super::worker_keys::{
    MAX_PLACE_COUNT, find_place, find_worker, is_key_of, keys_of_a_worker_differ,
};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn address_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// Whether these are batches with all `addresses`.
pub open spec fn are_addresses_of(batches: Seq<RecordBatch>, addresses: Rows) -> bool {
    &&& forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == address_types()
    &&& rows_of_items(batches, rows_in()) == addresses
}

/// Whether `row` can be an address: a key that is not negative, or NULL, and a county.
pub open spec fn is_checked_address(row: Row) -> bool {
    &&& row.len() == 2
    &&& row[0] == Value::Null || row[0] is Integer
    &&& row[0] matches Value::Integer(key) ==> 0 <= key < key_count()
    &&& row[1] == Value::Null || row[1] is Text
}

/// Whether no address has a negative key.
pub open spec fn are_all_checked(addresses: Rows) -> bool {
    forall|row: Row| #[trigger] addresses.count(row) > 0 ==> is_checked_address(row)
}

/// Whether no address has a negative key, and each address of `worker` has its own key.
pub open spec fn are_checked_addresses(addresses: Rows, worker: int, worker_count: int) -> bool {
    &&& are_all_checked(addresses)
    &&& forall|key: int|
        is_key_of(key, worker, worker_count) ==> (#[trigger] rows_with_key(addresses, 0)(key)).len()
            <= 1
}

/// What a worker has at the place of a key that no address has.
const UNSEEN: u32 = u32::MAX;

/// What it has at the place of an address whose county is NULL.
const NO_COUNTY: u32 = u32::MAX - 1;

/// The counties of the addresses of one worker.
pub struct AddressCounties {
    names: CountyNames,
    /// The number of the county of each address, by the place of the address.
    numbers: Vec<u32>,
}

impl AddressCounties {
    closed spec fn entry_at(&self, place: int) -> u32 {
        if 0 <= place < self.numbers.len() {
            self.numbers[place]
        } else {
            UNSEEN
        }
    }

    /// The number of the county of the address with `key`, if there is such an address and it
    /// has a county.
    pub closed spec fn number_of(&self, key: int, worker_count: int) -> Option<int> {
        let entry = self.entry_at(key / worker_count);
        if entry < NO_COUNTY {
            Some(entry as int)
        } else {
            None
        }
    }

    /// The same for every key.
    pub open spec fn numbers(&self, worker_count: int) -> spec_fn(int) -> Option<int> {
        |key: int| self.number_of(key, worker_count)
    }

    /// Whether the worker has what `addresses` have for `key`: nothing, or one address without
    /// a county, or one address with the county whose number it has.
    closed spec fn knows(&self, key: int, addresses: Rows, worker_count: int) -> bool {
        let with_key = rows_with_key(addresses, 0)(key);
        let entry = self.entry_at(key / worker_count);
        if entry == UNSEEN {
            with_key == Multiset::<Row>::empty()
        } else if entry == NO_COUNTY {
            with_key == Multiset::singleton(seq![Value::Integer(key), Value::Null])
        } else {
            &&& entry < self.names.names().len()
            &&& with_key == Multiset::singleton(
                seq![Value::Integer(key), Value::Text(self.names.names()[entry as int])],
            )
        }
    }

    /// Whether the worker has the county of each of its addresses among `addresses`.
    pub closed spec fn is_right(&self, addresses: Rows, worker: int, worker_count: int) -> bool {
        &&& self.names.invariant()
        &&& forall|key: int|
            is_key_of(key, worker, worker_count) ==> #[trigger] self.knows(
                key,
                addresses,
                worker_count,
            )
    }

    /// The names of the counties, by their numbers.
    pub closed spec fn names(&self) -> Seq<Seq<u8>> {
        self.names.names()
    }

    /// The names are different ones.
    proof fn names_are_right(&self, addresses: Rows, worker: int, worker_count: int)
        requires
            self.is_right(addresses, worker, worker_count),
        ensures
            self.names.invariant(),
    {
    }

    /// The names themselves.
    pub fn take_names(self, addresses: Ghost<Rows>, worker: Ghost<int>, worker_count: Ghost<int>) -> (names:
        Vec<Vec<u8>>)
        requires
            self.is_right(addresses@, worker@, worker_count@),
        ensures
            bytes_of_names(names@) == self.names(),
            are_different_names(bytes_of_names(names@)),
            names.len() <= MAX_NAME_COUNT,
    {
        self.names.take_names()
    }

    /// An address of the worker is in a county with a name if the worker has the number of that
    /// name for it.
    pub proof fn address_lives_in_its_county(
        &self,
        addresses: Rows,
        worker: int,
        worker_count: int,
        key: int,
        name: Seq<u8>,
    )
        requires
            self.is_right(addresses, worker, worker_count),
            is_key_of(key, worker, worker_count),
        ensures
            lives_in(addresses, Value::Integer(key), Value::Text(name)) == (self.number_of(
                key,
                worker_count,
            ) matches Some(number) && number < self.names().len() && self.names()[number]
                == name),
            self.number_of(key, worker_count) matches Some(number) ==> 0 <= number
                < self.names().len(),
    {
        let row = seq![Value::Integer(key), Value::Text(name)];
        let with_key = rows_with_key(addresses, 0)(key);
        assert(self.knows(key, addresses, worker_count));
        assert(with_key.count(row) == addresses.count(row));
        let entry = self.entry_at(key / worker_count);
        if entry == UNSEEN {
        } else if entry == NO_COUNTY {
            let only = seq![Value::Integer(key), Value::Null];
            assert(only[1] != row[1]);
        } else {
            let known = seq![Value::Integer(key), Value::Text(self.names.names()[entry as int])];
            if self.names.names()[entry as int] == name {
                assert(known =~= row);
            } else {
                assert(known[1] != row[1]);
            }
        }
    }

    /// The number of the county of the address with `key`, if there is such an address and it
    /// has a county.
    #[inline(always)]
    pub fn find(&self, key: u32, worker_count: usize) -> (number: Option<u32>)
        requires
            worker_count > 0,
        ensures
            self.number_of(key as int, worker_count as int) == match number {
                Some(number) => Some(number as int),
                None => None::<int>,
            },
    {
        let place = find_place(key, worker_count);
        if place >= self.numbers.len() {
            return None;
        }
        let entry = self.numbers[place];
        if entry < NO_COUNTY {
            Some(entry)
        } else {
            None
        }
    }

    /// One more address that is not one of the worker changes nothing.
    proof fn other_address_is_not_known(&self, addresses: Rows, row: Row, worker: int, worker_count: int)
        requires
            self.is_right(addresses, worker, worker_count),
            !(row[0] matches Value::Integer(key) && is_key_of(key, worker, worker_count)),
        ensures
            self.is_right(addresses.insert(row), worker, worker_count),
    {
        let more = addresses.insert(row);
        assert forall|key: int| is_key_of(key, worker, worker_count) implies #[trigger] self.knows(
            key,
            more,
            worker_count,
        ) by {
            assert(self.knows(key, addresses, worker_count));
            assert(rows_with_key(more, 0)(key) =~= rows_with_key(addresses, 0)(key));
        }
    }

    /// Reads the addresses, and finds the county of each address of `worker`. Fails if an
    /// address has a negative key, or if one of the worker has the key of another or has no
    /// place, or if there are too many counties.
    pub fn check(batches: &[RecordBatch], worker: usize, worker_count: usize) -> (known: Result<
        Self,
        UnaryError,
    >)
        requires
            forall|b: int|
                0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == address_types(),
            worker < worker_count,
        ensures
            known matches Ok(known) ==> {
                let addresses = rows_of_items(batches@, rows_in());
                &&& known.is_right(addresses, worker as int, worker_count as int)
                &&& are_checked_addresses(addresses, worker as int, worker_count as int)
            },
    {
        let ghost nothing = Multiset::<Row>::empty();
        let ghost owner = worker as int;
        let ghost count = worker_count as int;
        let mut known = AddressCounties { names: CountyNames::new(), numbers: Vec::new() };
        assert(known.is_right(nothing, owner, count)) by {
            assert forall|key: int| is_key_of(key, owner, count) implies #[trigger] known.knows(
                key,
                nothing,
                count,
            ) by {
                assert(rows_with_key(nothing, 0)(key) =~= nothing);
            }
        }
        assert(batches@.take(0) =~= Seq::empty());
        for b in 0..batches.len()
            invariant
                forall|b: int|
                    0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types()
                        == address_types(),
                worker < worker_count,
                owner == worker,
                count == worker_count,
                nothing == Multiset::<Row>::empty(),
                known.is_right(rows_of_items(batches@.take(b as int), rows_in()), owner, count),
                are_all_checked(rows_of_items(batches@.take(b as int), rows_in())),
        {
            let batch = &batches[b];
            let ghost earlier = rows_of_items(batches@.take(b as int), rows_in());
            let ghost rows = batch.rows();
            proof {
                assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
                assert(batches@.take(b + 1).last() == batches[b as int]);
                assert(rows_of_items(batches@.take(b + 1), rows_in()) =~= earlier.add(
                    rows.to_multiset(),
                ));
                batch.values_have_their_types();
                assert(rows.take(0) =~= Seq::empty());
                assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
            }
            let keys = batch.read_column::<i32>(0);
            let counties = batch.read_column::<&[u8]>(1);
            let row_count = batch.count_rows();
            for i in 0..row_count
                invariant
                    worker < worker_count,
                    owner == worker,
                    count == worker_count,
                    rows == batch.rows(),
                    row_count == rows.len(),
                    keys@.len() == rows.len(),
                    counties@.len() == rows.len(),
                    forall|row: int|
                        0 <= row < rows.len() ==> {
                            &&& (#[trigger] rows[row]).len() == 2
                            &&& rows[row][0] == value_or_null(keys@[row])
                            &&& rows[row][1] == value_or_null(counties@[row])
                        },
                    known.is_right(earlier.add(rows.take(i as int).to_multiset()), owner, count),
                    are_all_checked(earlier.add(rows.take(i as int).to_multiset())),
            {
                let ghost row = rows[i as int];
                let ghost seen = earlier.add(rows.take(i as int).to_multiset());
                let ghost more = earlier.add(rows.take(i + 1).to_multiset());
                proof {
                    assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
                    assert(more =~= seen.insert(row));
                }
                let Some(key) = keys.read(i) else {
                    proof {
                        known.other_address_is_not_known(seen, row, owner, count);
                        assert forall|other: Row| #[trigger]
                            more.count(other) > 0 implies is_checked_address(other) by {
                            if other != row {
                                assert(seen.count(other) > 0);
                            }
                        }
                    }
                    continue ;
                };
                if key < 0 {
                    return Err(create_error("an address has a negative key"));
                }
                proof {
                    assert forall|other: Row| #[trigger]
                        more.count(other) > 0 implies is_checked_address(other) by {
                        if other != row {
                            assert(seen.count(other) > 0);
                        }
                    }
                }
                let key = key as u32;
                if find_worker(key, worker_count) != worker {
                    proof {
                        known.other_address_is_not_known(seen, row, owner, count);
                    }
                    continue ;
                }
                let place = find_place(key, worker_count);
                if place >= MAX_PLACE_COUNT {
                    return Err(create_error("the key of an address is too large for a worker"));
                }
                let ghost before = known;
                while known.numbers.len() <= place
                    invariant
                        known.names == before.names,
                        known.numbers.len() >= before.numbers.len(),
                        forall|j: int|
                            0 <= j < before.numbers.len() ==> known.numbers[j]
                                == before.numbers[j],
                        forall|j: int|
                            before.numbers.len() <= j < known.numbers.len() ==> known.numbers[j]
                                == UNSEEN,
                    decreases place + 1 - known.numbers.len(),
                {
                    known.numbers.push(UNSEEN);
                }
                if known.numbers[place] != UNSEEN {
                    return Err(create_error("two addresses have the same key"));
                }
                let entry = match counties.read(i) {
                    Some(name) => {
                        proof {
                            before.names_are_right(seen, owner, count);
                        }
                        known.names.find_or_add(name)?
                    },
                    None => NO_COUNTY,
                };
                known.numbers[place] = entry;
                proof {
                    let names = known.names.names();
                    assert(before.names.names().is_prefix_of(names));
                    assert(entry < NO_COUNTY ==> entry < names.len() && row =~= seq![
                        Value::Integer(key as int),
                        Value::Text(names[entry as int]),
                    ]);
                    assert(entry == NO_COUNTY ==> row =~= seq![
                        Value::Integer(key as int),
                        Value::Null,
                    ]);
                    assert forall|other: int| is_key_of(other, owner, count) implies #[trigger] known.knows(
                        other,
                        more,
                        count,
                    ) by {
                        let with_key = rows_with_key(seen, 0)(other);
                        assert(before.knows(other, seen, count));
                        if other == key {
                            assert(before.entry_at(other / count) == UNSEEN);
                            assert(row[0] == Value::Integer(other));
                            assert(with_key =~= Multiset::<Row>::empty());
                            assert(rows_with_key(more, 0)(other) =~= with_key.insert(row));
                            assert(rows_with_key(more, 0)(other) =~= Multiset::singleton(row));
                        } else {
                            if other / count == place {
                                keys_of_a_worker_differ(other, key as int, count);
                            }
                            assert(known.entry_at(other / count) == before.entry_at(other / count));
                            assert(rows_with_key(more, 0)(other) =~= with_key);
                            let known_entry = before.entry_at(other / count);
                            if known_entry < NO_COUNTY {
                                assert(names[known_entry as int] == before.names.names()[known_entry as int]);
                            }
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
            let addresses = rows_of_items(batches@, rows_in());
            assert forall|key: int| is_key_of(key, owner, count) implies (#[trigger] rows_with_key(
                addresses,
                0,
            )(key)).len() <= 1 by {
                assert(known.knows(key, addresses, count));
            }
        }
        Ok(known)
    }
}

} // verus!
