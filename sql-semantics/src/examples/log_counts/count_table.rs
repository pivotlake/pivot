//! Counts of the rows of each service, which are found by the service.

use super::super::hash_index::HashIndex;
#[cfg(verus_only)]
use super::super::hash_index::is_last_with_hash;
use super::service_counts::ServiceCounts;
#[cfg(verus_only)]
use super::service_counts::{ServiceCount, text_value, view_text};
#[cfg(verus_only)]
use crate::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, add_group, add_to_group, aggregate_each, are_group_keys,
    have_key,
};
#[cfg(verus_only)]
use crate::pipeline::batch::{ColumnValue, value_or_null};
#[cfg(verus_only)]
use crate::pipeline::bytes::hash_of_bytes;
use crate::pipeline::bytes::{are_same_bytes, hash_bytes};
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::{OperatorError, create_error};
#[cfg(verus_only)]
use crate::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
use crate::sql::value::Rows;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `GROUP BY service`
pub open spec fn by_service() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

/// `count(*)`
pub open spec fn count_star() -> Seq<AggregateFunction> {
    seq![AggregateFunction::CountStar]
}

pub proof fn key_is_the_service(row: Row)
    ensures
        evaluate_group_key(by_service(), row) == seq![row[1]],
{
    assert(evaluate_group_key(by_service(), row) =~= seq![row[1]]);
}

pub open spec fn keys_of(counts: Seq<ServiceCount>) -> Seq<Row> {
    counts.map_values(|count: ServiceCount| seq![text_value(count.service)])
}

/// Whether there is one count for each service of `rows`, and it is right.
pub closed spec fn are_counts_of(counts: Seq<ServiceCount>, rows: Rows) -> bool {
    &&& are_group_keys(keys_of(counts), rows, by_service())
    &&& forall|i: int|
        0 <= i < counts.len() ==> (#[trigger] counts[i]).count == select_group(
            rows,
            by_service(),
            keys_of(counts)[i],
        ).len()
}

pub open spec fn hash_of_service(service: Value) -> u64 {
    match service {
        Value::Text(service) => hash_of_bytes(service),
        _ => 0,
    }
}

pub fn hash_service(service: Option<&[u8]>) -> (hash: u64)
    ensures
        hash == hash_of_service(value_or_null(service)),
{
    match service {
        Some(service) => hash_bytes(service),
        None => 0,
    }
}

fn is_same_service(left: Option<&[u8]>, right: Option<&[u8]>) -> (is_same: bool)
    ensures
        is_same == (value_or_null(left) == value_or_null(right)),
{
    match (left, right) {
        (Some(left), Some(right)) => are_same_bytes(left, right),
        (None, None) => true,
        _ => false,
    }
}

/// The worker that adds up the counts of the service with this hash.
pub open spec fn worker_of_hash(hash: u64, worker_count: int) -> int {
    (hash >> 32) as int % worker_count
}

/// The worker that adds up the counts of the group with this key.
pub open spec fn worker_of_group(worker_count: int) -> spec_fn(Row) -> int {
    |key: Row| worker_of_hash(hash_of_service(key[0]), worker_count)
}

/// Whether `worker` adds up the counts of all these rows.
pub open spec fn are_rows_for(rows: Rows, worker: int, worker_count: int) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> worker_of_group(worker_count)(
            evaluate_group_key(by_service(), row),
        ) == worker
}

/// The counts of the services of some rows.
pub struct CountTable {
    counts: ServiceCounts,
    index: HashIndex,
    rows: Ghost<Rows>,
}

impl CountTable {
    pub closed spec fn is_right(&self) -> bool {
        &&& self.counts.is_consistent()
        &&& are_counts_of(self.counts@, self.rows@)
        &&& self.index.is_consistent()
        &&& self.index.hashes().len() == self.counts@.len()
        &&& forall|i: int|
            0 <= i < self.counts@.len() ==> #[trigger] self.index.hashes()[i] == hash_of_service(
                text_value(self.counts@[i].service),
            )
    }

    pub closed spec fn rows(&self) -> Rows {
        self.rows@
    }

    pub fn new(allocator: &mut SlabAllocator) -> (table: Self)
        ensures
            table.is_right(),
            table.rows() == Multiset::<Row>::empty(),
    {
        let table = CountTable {
            counts: ServiceCounts::create(),
            index: HashIndex::new(allocator),
            rows: Ghost(Multiset::empty()),
        };
        assert(keys_of(table.counts@) =~= Seq::empty());
        table
    }

    /// Where the count of `service` is.
    fn find(&self, service: Option<&[u8]>, hash: u64) -> (found: Option<usize>)
        requires
            self.is_right(),
            hash == hash_of_service(value_or_null(service)),
        ensures
            match found {
                Some(found) => {
                    &&& found < self.counts@.len()
                    &&& text_value(self.counts@[found as int].service) == value_or_null(service)
                },
                None => !keys_of(self.counts@).contains(seq![value_or_null(service)]),
            },
    {
        let mut candidate = self.index.find_last(hash);
        let ghost mut end = self.counts@.len() as int;
        while let Some(i) = candidate
            invariant
                self.is_right(),
                end <= self.counts@.len(),
                is_last_with_hash(candidate, self.index.hashes(), hash, end),
                forall|other: int|
                    end <= other < self.counts@.len() && #[trigger] self.index.hashes()[other]
                        == hash ==> text_value(self.counts@[other].service) != value_or_null(
                        service,
                    ),
            ensures
                candidate is None,
            decreases end,
        {
            if is_same_service(self.counts.service(i), service) {
                return Some(i);
            }
            proof {
                end = i as int;
            }
            candidate = self.index.find_before(i, hash);
        }
        proof {
            let key = seq![value_or_null(service)];
            if keys_of(self.counts@).contains(key) {
                let item = keys_of(self.counts@).index_of(key);
                assert(keys_of(self.counts@)[item][0] == key[0]);
                assert(self.index.hashes()[item] == hash);
            }
        }
        None
    }

    /// Counts `more` rows of `service`.
    pub fn add(
        &mut self,
        allocator: &mut SlabAllocator,
        service: Option<&[u8]>,
        hash: u64,
        count: i64,
        more: Ghost<Rows>,
    ) -> (result: Result<(), OperatorError>)
        requires
            old(self).is_right(),
            hash == hash_of_service(value_or_null(service)),
            count == more@.len(),
            count > 0,
            have_key(more@, by_service(), seq![value_or_null(service)]),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).rows() == old(self).rows().add(more@)
            },
    {
        let ghost rows = self.rows@;
        let ghost before = self.counts@;
        let ghost key = seq![value_or_null(service)];
        match self.find(service, hash) {
            Some(found) => {
                let Some(count) = self.counts.count(found).checked_add(count) else {
                    return Err(create_error("a count does not fit into 64 bits"));
                };
                self.counts.set_count(found, count);
                proof {
                    assert(keys_of(before)[found as int] =~= key);
                    assert(keys_of(self.counts@) =~= keys_of(before));
                    add_to_group(keys_of(before), rows, by_service(), found as int, more@);
                }
            },
            None => {
                self.counts.push(allocator, service, count)?;
                self.index.add(allocator, hash)?;
                proof {
                    assert(keys_of(self.counts@) =~= keys_of(before).push(key));
                    add_group(keys_of(before), rows, by_service(), key, more@);
                    assert forall|i: int| 0 <= i < self.counts@.len() implies (
                    #[trigger] self.counts@[i]).count == select_group(
                        rows.add(more@),
                        by_service(),
                        keys_of(self.counts@)[i],
                    ).len() by {
                        if i < before.len() {
                            assert(self.counts@[i] == before[i]);
                            assert(keys_of(self.counts@)[i] == keys_of(before)[i]);
                        }
                    }
                }
            },
        }
        self.rows = Ghost(rows.add(more@));
        Ok(())
    }
}

/// The rows of the services that `keys` name.
spec fn rows_with_keys(rows: Rows, keys: Seq<Row>) -> Rows {
    rows.filter(|row: Row| keys.contains(evaluate_group_key(by_service(), row)))
}

/// The rows of one more service.
proof fn add_rows_of_key(rows: Rows, keys: Seq<Row>, i: int)
    requires
        0 <= i < keys.len(),
        keys.no_duplicates(),
    ensures
        rows_with_keys(rows, keys.take(i + 1)) == rows_with_keys(rows, keys.take(i)).add(
            select_group(rows, by_service(), keys[i]),
        ),
{
    let (some, more) = (keys.take(i), keys.take(i + 1));
    assert forall|key: Row| more.contains(key) == (some.contains(key) || key == keys[i]) by {
        if more.contains(key) {
            let j = more.index_of(key);
            assert(j < i ==> some[j] == key);
        }
        if some.contains(key) {
            assert(more[some.index_of(key)] == key);
        }
        assert(more[i] == keys[i]);
    }
    assert(!some.contains(keys[i])) by {
        if some.contains(keys[i]) {
            let j = some.index_of(keys[i]);
            assert(keys[j] == keys[i]);
        }
    }
    assert(rows_with_keys(rows, more) =~= rows_with_keys(rows, some).add(
        select_group(rows, by_service(), keys[i]),
    ));
}

impl CountTable {
    /// Adds the counts of another worker.
    pub fn add_all(
        &mut self,
        allocator: &mut SlabAllocator,
        counts: &ServiceCounts,
        rows: Ghost<Rows>,
    ) -> (result: Result<(), OperatorError>)
        requires
            old(self).is_right(),
            counts.is_consistent(),
            are_counts_of(counts@, rows@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).rows() == old(self).rows().add(rows@)
            },
    {
        let ghost before = self.rows@;
        let ghost keys = keys_of(counts@);
        let ghost rows = rows@;
        proof {
            assert(rows_with_keys(rows, keys.take(0)) =~= Multiset::empty());
            assert(before.add(rows_with_keys(rows, keys.take(0))) =~= before);
        }
        for i in 0..counts.len()
            invariant
                self.is_right(),
                counts.is_consistent(),
                are_counts_of(counts@, rows),
                keys == keys_of(counts@),
                self.rows@ == before.add(rows_with_keys(rows, keys.take(i as int))),
        {
            let ghost group = select_group(rows, by_service(), keys[i as int]);
            let service = counts.service(i);
            let hash = hash_service(service);
            assert(keys[i as int] =~= seq![value_or_null(service)]);
            self.add(allocator, service, hash, counts.count(i), Ghost(group))?;
            proof {
                add_rows_of_key(rows, keys, i as int);
                assert(self.rows@ =~= before.add(rows_with_keys(rows, keys.take(i + 1))));
            }
        }
        proof {
            assert(keys.take(keys.len() as int) =~= keys);
            assert(rows_with_keys(rows, keys) =~= rows);
        }
        Ok(())
    }

    pub fn is_empty(&self) -> (is_empty: bool)
        ensures
            is_empty == self.has_no_counts(),
    {
        self.counts.is_empty()
    }

    pub closed spec fn has_no_counts(&self) -> bool {
        self.counts@.len() == 0
    }

    pub proof fn has_no_rows(&self)
        requires
            self.is_right(),
            self.has_no_counts(),
        ensures
            self.rows() == Multiset::<Row>::empty(),
    {
        assert(keys_of(self.counts@) =~= Seq::empty());
        assert(self.rows() =~= Multiset::empty()) by {
            if self.rows().len() > 0 {
                let row = self.rows().choose();
                assert(self.rows().count(row) > 0);
            }
        }
    }

    pub proof fn has_rows(&self)
        requires
            self.is_right(),
            !self.has_no_counts(),
        ensures
            self.rows() != Multiset::<Row>::empty(),
    {
        assert(self.rows() != Multiset::<Row>::empty()) by {
            if self.rows() == Multiset::<Row>::empty() {
                assert(select_group(self.rows(), by_service(), keys_of(self.counts@)[0])
                    =~= Multiset::empty());
            }
        }
    }

    pub fn into_counts(self) -> (counts: ServiceCounts)
        requires
            self.is_right(),
        ensures
            counts.is_consistent(),
            are_counts_of(counts@, self.rows()),
    {
        self.counts
    }
}

/// The row to return for a count.
pub open spec fn row_of_count() -> spec_fn(ServiceCount) -> Row {
    |count: ServiceCount| seq![text_value(count.service), Value::Integer(count.count as int)]
}

pub proof fn counts_are_the_aggregate(counts: Seq<ServiceCount>, rows: Rows)
    requires
        are_counts_of(counts, rows),
    ensures
        counts.map_values(row_of_count()).to_multiset() == aggregate(
            rows,
            by_service(),
            count_star(),
        ),
{
    let keys = keys_of(counts);
    let returned = counts.map_values(row_of_count());
    let expected = aggregate_each(keys, rows, by_service(), count_star());
    assert forall|i: int| 0 <= i < counts.len() implies returned[i] == #[trigger] expected[i] by {
        let group = select_group(rows, by_service(), keys[i]);
        assert(counts[i].count == group.len());
        let count = evaluate_aggregates(count_star(), group);
        assert(count =~= seq![Value::Integer(counts[i].count as int)]);
        assert(returned[i] =~= keys[i] + count);
    }
    assert(returned =~= expected);
    a_row_for_each_key_is_the_aggregate(keys, rows, by_service(), count_star());
}

} // verus!
