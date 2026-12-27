//! Finds the groups that can have a key, by the hash of the key.

use crate::pipeline::ring_memory::{RingVec, SlabAllocator};
use crate::pipeline::verified_operator::{OperatorError, create_error};
use vstd::prelude::*;

verus! {

/// Stands for no item.
const NO_ITEM: u32 = u32::MAX;

/// Numbers items `0`, `1` and so on, and finds them by their hash.
///
/// The hash of an item says which bucket it is in. Each bucket knows its last item, and each
/// item the one before it in its bucket.
pub struct HashIndex {
    /// The last item of each bucket.
    last_items: RingVec<u32>,
    /// For each item, the one before it in the same bucket.
    earlier_items: RingVec<u32>,
    /// The hash of each item.
    hashes: RingVec<u64>,
}

spec fn bucket_of(hash: u64, bucket_count: int) -> int {
    (hash & (bucket_count - 1) as u64) as int
}

/// Whether `item` is the last one before `end` in this bucket.
spec fn is_last_in_bucket(
    item: u32,
    hashes: Seq<u64>,
    bucket_count: int,
    bucket: int,
    end: int,
) -> bool {
    &&& item != NO_ITEM ==> item < end && bucket_of(hashes[item as int], bucket_count) == bucket
    &&& forall|other: int|
        0 <= other < end && (item == NO_ITEM || item < other) ==> bucket_of(
            #[trigger] hashes[other],
            bucket_count,
        ) != bucket
}

/// Whether `found` is the last item before `end` with this hash.
pub open spec fn is_last_with_hash(
    found: Option<usize>,
    hashes: Seq<u64>,
    hash: u64,
    end: int,
) -> bool {
    match found {
        Some(found) => {
            &&& found < end
            &&& hashes[found as int] == hash
            &&& forall|other: int| found < other < end ==> #[trigger] hashes[other] != hash
        },
        None => forall|other: int| 0 <= other < end ==> #[trigger] hashes[other] != hash,
    }
}

impl HashIndex {
    pub closed spec fn hashes(&self) -> Seq<u64> {
        self.hashes@
    }

    pub closed spec fn is_consistent(&self) -> bool {
        &&& self.hashes@.len() <= NO_ITEM
        &&& self.has_first_items(self.hashes@.len() as int)
    }

    /// Whether the first `count` items are in their buckets, and no others are.
    spec fn has_first_items(&self, count: int) -> bool {
        &&& self.last_items@.len() > 0
        &&& self.earlier_items@.len() == self.hashes@.len()
        &&& forall|bucket: int|
            0 <= bucket < self.last_items@.len() ==> is_last_in_bucket(
                #[trigger] self.last_items@[bucket],
                self.hashes@,
                self.last_items@.len() as int,
                bucket,
                count,
            )
        &&& forall|item: int|
            0 <= item < count ==> is_last_in_bucket(
                #[trigger] self.earlier_items@[item],
                self.hashes@,
                self.last_items@.len() as int,
                bucket_of(self.hashes@[item], self.last_items@.len() as int),
                item,
            )
    }

    pub fn new(allocator: &mut SlabAllocator) -> (index: Self)
        ensures
            index.is_consistent(),
            index.hashes() == Seq::<u64>::empty(),
    {
        HashIndex {
            last_items: RingVec::repeat(allocator, NO_ITEM, 16),
            earlier_items: RingVec::new(),
            hashes: RingVec::new(),
        }
    }

    /// The last item with `hash`.
    pub fn find_last(&self, hash: u64) -> (found: Option<usize>)
        requires
            self.is_consistent(),
        ensures
            is_last_with_hash(found, self.hashes(), hash, self.hashes().len() as int),
    {
        let bucket = self.find_bucket(hash);
        self.find_from(self.last_items.get(bucket), hash, Ghost(self.hashes@.len() as int))
    }

    /// The last item before `item` with the same hash, which is `hash`.
    pub fn find_before(&self, item: usize, hash: u64) -> (found: Option<usize>)
        requires
            self.is_consistent(),
            item < self.hashes().len(),
            self.hashes()[item as int] == hash,
        ensures
            is_last_with_hash(found, self.hashes(), hash, item as int),
    {
        self.find_from(self.earlier_items.get(item), hash, Ghost(item as int))
    }

    fn find_bucket(&self, hash: u64) -> (bucket: usize)
        requires
            self.last_items@.len() > 0,
        ensures
            bucket == bucket_of(hash, self.last_items@.len() as int),
            bucket < self.last_items@.len(),
    {
        let mask = (self.last_items.len() - 1) as u64;
        assert(hash & mask <= mask) by (bit_vector);
        (hash & mask) as usize
    }

    /// Goes back from `item`, the last one before `end` in the bucket of `hash`, to one with
    /// this hash.
    fn find_from(&self, item: u32, hash: u64, end: Ghost<int>) -> (found: Option<usize>)
        requires
            self.is_consistent(),
            end@ <= self.hashes@.len(),
            is_last_in_bucket(
                item,
                self.hashes@,
                self.last_items@.len() as int,
                bucket_of(hash, self.last_items@.len() as int),
                end@,
            ),
        ensures
            is_last_with_hash(found, self.hashes@, hash, end@),
    {
        let mut item = item;
        let ghost mut before = end@;
        while item != NO_ITEM
            invariant
                self.is_consistent(),
                before <= end@ <= self.hashes@.len(),
                is_last_in_bucket(
                    item,
                    self.hashes@,
                    self.last_items@.len() as int,
                    bucket_of(hash, self.last_items@.len() as int),
                    before,
                ),
                forall|other: int|
                    before <= other < end@ ==> #[trigger] self.hashes@[other] != hash,
            decreases before,
        {
            if self.hashes.get(item as usize) == hash {
                return Some(item as usize);
            }
            proof {
                before = item as int;
            }
            item = self.earlier_items.get(item as usize);
        }
        None
    }

    /// Adds the next item. Fails if there are too many to number them.
    pub fn add(&mut self, allocator: &mut SlabAllocator, hash: u64) -> (result: Result<
        (),
        OperatorError,
    >)
        requires
            old(self).is_consistent(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self).hashes() == old(self).hashes().push(hash)
            },
    {
        let count = self.hashes.len();
        if count >= NO_ITEM as usize {
            return Err(create_error("more items than an index can number"));
        }
        if count >= self.last_items.len() && self.last_items.len() <= usize::MAX / 2 {
            self.double_buckets(allocator);
        }
        let ghost before = *self;
        self.hashes.push(allocator, hash);
        self.earlier_items.push(allocator, NO_ITEM);
        proof {
            let (all, bucket_count) = (self.hashes@, self.last_items@.len() as int);
            assert forall|bucket: int| 0 <= bucket < self.last_items@.len() implies is_last_in_bucket(
                #[trigger] self.last_items@[bucket],
                all,
                bucket_count,
                bucket,
                count as int,
            ) by {
                let item = before.last_items@[bucket];
                assert(is_last_in_bucket(item, before.hashes@, bucket_count, bucket, count as int));
                assert forall|other: int| 0 <= other < count implies #[trigger] all[other] == before.hashes@[other] by {}
            }
            assert forall|item: int| 0 <= item < count implies is_last_in_bucket(
                #[trigger] self.earlier_items@[item],
                all,
                bucket_count,
                bucket_of(all[item], bucket_count),
                item,
            ) by {
                let earlier = before.earlier_items@[item];
                let bucket = bucket_of(before.hashes@[item], bucket_count);
                assert(is_last_in_bucket(earlier, before.hashes@, bucket_count, bucket, item));
                assert forall|other: int| 0 <= other < count implies #[trigger] all[other] == before.hashes@[other] by {}
            }
        }
        self.put_in_bucket(count);
        Ok(())
    }

    /// Puts `item` in its bucket, after all items before it.
    fn put_in_bucket(&mut self, item: usize)
        requires
            item < old(self).hashes@.len() <= NO_ITEM,
            old(self).has_first_items(item as int),
        ensures
            final(self).has_first_items(item + 1),
            final(self).hashes@ == old(self).hashes@,
            final(self).last_items@.len() == old(self).last_items@.len(),
    {
        let ghost before = *self;
        let bucket = self.find_bucket(self.hashes.get(item));
        self.earlier_items.set(item, self.last_items.get(bucket));
        self.last_items.set(bucket, item as u32);
        proof {
            let (hashes, bucket_count) = (self.hashes@, self.last_items@.len() as int);
            assert forall|b: int| 0 <= b < self.last_items@.len() implies is_last_in_bucket(
                #[trigger] self.last_items@[b],
                hashes,
                bucket_count,
                b,
                item + 1,
            ) by {
                assert(is_last_in_bucket(before.last_items@[b], hashes, bucket_count, b, item as int));
            }
            assert forall|i: int| 0 <= i < item + 1 implies is_last_in_bucket(
                #[trigger] self.earlier_items@[i],
                hashes,
                bucket_count,
                bucket_of(hashes[i], bucket_count),
                i,
            ) by {
                if i < item {
                    assert(self.earlier_items@[i] == before.earlier_items@[i]);
                } else {
                    assert(self.earlier_items@[i] == before.last_items@[bucket as int]);
                }
            }
        }
    }

    fn double_buckets(&mut self, allocator: &mut SlabAllocator)
        requires
            old(self).is_consistent(),
            old(self).last_items@.len() <= usize::MAX / 2,
        ensures
            final(self).is_consistent(),
            final(self).hashes@ == old(self).hashes@,
    {
        let bucket_count = self.last_items.len() * 2;
        self.last_items = RingVec::repeat(allocator, NO_ITEM, bucket_count);
        for item in 0..self.hashes.len()
            invariant
                self.hashes@ == old(self).hashes@,
                self.hashes@.len() <= NO_ITEM,
                self.last_items@.len() == bucket_count,
                self.has_first_items(item as int),
        {
            self.put_in_bucket(item);
        }
    }
}

} // verus!
