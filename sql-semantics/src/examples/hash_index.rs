//! Finds the groups that can have a key, by the hash of the key.

use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
use dispatch::UnaryError;
use dispatch::memory::MultiSlabBuffer;
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

/// Numbers items `0`, `1` and so on, and finds them by their hash.
///
/// The hash of an item says which bucket it is in. Each bucket has a link to its last item, and
/// each item to the one before it in its bucket. A link is the number of the item plus one, or 0
/// if there is none.
pub struct HashIndex {
    /// The link of each bucket.
    last_items: MultiSlabBuffer<u32>,
    /// The hash and the link of each item. Those after the first `count` can be any.
    items: MultiSlabBuffer<(u64, u32)>,
    count: usize,
    /// How many buckets there are, and how many items there is room for.
    capacity: usize,
}

spec fn bucket_of(hash: u64, bucket_count: int) -> int {
    (hash & (bucket_count - 1) as u64) as int
}

/// Whether `link` leads to the last item before `end` in this bucket.
spec fn is_link_to_last(
    link: u32,
    hashes: Seq<u64>,
    bucket_count: int,
    bucket: int,
    end: int,
) -> bool {
    &&& link <= end
    &&& link > 0 ==> bucket_of(hashes[link - 1], bucket_count) == bucket
    &&& forall|other: int|
        link <= other < end ==> bucket_of(#[trigger] hashes[other], bucket_count) != bucket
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
        Seq::new(self.count as nat, |item: int| self.items.values()[item].0)
    }

    pub closed spec fn is_consistent(&self) -> bool {
        &&& self.count <= self.capacity
        &&& 0 < self.capacity <= u32::MAX
        &&& self.items.values().len() == self.capacity
        &&& self.last_items.values().len() == self.capacity
        &&& forall|bucket: int|
            0 <= bucket < self.capacity ==> is_link_to_last(
                #[trigger] self.last_items.values()[bucket],
                self.hashes(),
                self.capacity as int,
                bucket,
                self.count as int,
            )
        &&& forall|item: int|
            0 <= item < self.count ==> is_link_to_last(
                (#[trigger] self.items.values()[item]).1,
                self.hashes(),
                self.capacity as int,
                bucket_of(self.hashes()[item], self.capacity as int),
                item,
            )
    }

    pub fn new(allocator: &mut SlabAllocator) -> (index: Self)
        ensures
            index.is_consistent(),
            index.hashes() == Seq::<u64>::empty(),
    {
        HashIndex::with_capacity(allocator, 16)
    }

    fn with_capacity(allocator: &mut SlabAllocator, capacity: usize) -> (index: Self)
        requires
            0 < capacity <= u32::MAX,
        ensures
            index.is_consistent(),
            index.hashes() == Seq::<u64>::empty(),
            index.capacity == capacity,
    {
        let index = HashIndex {
            last_items: allocator.create_multi_slab_buffer(capacity, true),
            items: allocator.create_multi_slab_buffer(capacity, false),
            count: 0,
            capacity,
        };
        assert(index.hashes() =~= Seq::empty());
        index
    }

    /// The last item with `hash`.
    pub fn find_last(&self, hash: u64) -> (found: Option<usize>)
        requires
            self.is_consistent(),
        ensures
            is_last_with_hash(found, self.hashes(), hash, self.hashes().len() as int),
    {
        let bucket = self.find_bucket(hash);
        self.find_from(self.last_items[bucket], hash, Ghost(self.count as int))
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
        let (_, link) = self.items[item];
        self.find_from(link, hash, Ghost(item as int))
    }

    fn find_bucket(&self, hash: u64) -> (bucket: usize)
        requires
            self.capacity > 0,
        ensures
            bucket == bucket_of(hash, self.capacity as int),
            bucket < self.capacity,
    {
        let mask = (self.capacity - 1) as u64;
        assert(hash & mask <= mask) by (bit_vector);
        (hash & mask) as usize
    }

    /// Follows `link`, which leads to the last item before `end` in the bucket of `hash`, to an
    /// item with this hash.
    fn find_from(&self, link: u32, hash: u64, end: Ghost<int>) -> (found: Option<usize>)
        requires
            self.is_consistent(),
            end@ <= self.count,
            is_link_to_last(
                link,
                self.hashes(),
                self.capacity as int,
                bucket_of(hash, self.capacity as int),
                end@,
            ),
        ensures
            is_last_with_hash(found, self.hashes(), hash, end@),
    {
        let mut link = link;
        let ghost mut before = end@;
        while link > 0
            invariant
                self.is_consistent(),
                before <= end@ <= self.count,
                is_link_to_last(
                    link,
                    self.hashes(),
                    self.capacity as int,
                    bucket_of(hash, self.capacity as int),
                    before,
                ),
                forall|other: int|
                    before <= other < end@ ==> #[trigger] self.hashes()[other] != hash,
            decreases before,
        {
            let item = (link - 1) as usize;
            let (hash_of_item, earlier) = self.items[item];
            assert(self.hashes()[item as int] == hash_of_item);
            if hash_of_item == hash {
                return Some(item);
            }
            proof {
                before = item as int;
            }
            link = earlier;
        }
        None
    }

    /// Adds the next item. Fails if there are too many to number them.
    pub fn add(&mut self, allocator: &mut SlabAllocator, hash: u64) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_consistent(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self).hashes() == old(self).hashes().push(hash)
            },
    {
        if self.count == self.capacity {
            if self.capacity > (u32::MAX / 2) as usize {
                return Err(create_error("more items than an index can number"));
            }
            let mut larger = HashIndex::with_capacity(allocator, self.capacity * 2);
            for item in 0..self.count
                invariant
                    self.is_consistent(),
                    self.count == self.capacity,
                    larger.is_consistent(),
                    larger.capacity == self.capacity * 2,
                    larger.hashes() == self.hashes().take(item as int),
            {
                let (hash, _) = self.items[item];
                larger.put(hash);
                assert(larger.hashes() =~= self.hashes().take(item + 1));
            }
            assert(larger.hashes() =~= self.hashes());
            *self = larger;
        }
        self.put(hash);
        Ok(())
    }

    /// Adds an item for which there is room.
    fn put(&mut self, hash: u64)
        requires
            old(self).is_consistent(),
            old(self).hashes().len() < old(self).capacity,
        ensures
            final(self).is_consistent(),
            final(self).hashes() == old(self).hashes().push(hash),
            final(self).capacity == old(self).capacity,
    {
        let bucket = self.find_bucket(hash);
        let item = self.count;
        self.items[item] = (hash, self.last_items[bucket]);
        self.last_items[bucket] = (item + 1) as u32;
        self.count = item + 1;
        proof {
            let (before, hashes, bucket_count) = (*old(self), self.hashes(), self.capacity as int);
            assert(hashes =~= before.hashes().push(hash));
            assert forall|b: int| 0 <= b < self.capacity implies is_link_to_last(
                #[trigger] self.last_items.values()[b],
                hashes,
                bucket_count,
                b,
                item + 1,
            ) by {
                assert(is_link_to_last(
                    before.last_items.values()[b],
                    before.hashes(),
                    bucket_count,
                    b,
                    item as int,
                ));
                assert forall|other: int| 0 <= other < item implies #[trigger] hashes[other]
                    == before.hashes()[other] by {}
            }
            assert forall|i: int| 0 <= i < item + 1 implies is_link_to_last(
                (#[trigger] self.items.values()[i]).1,
                hashes,
                bucket_count,
                bucket_of(hashes[i], bucket_count),
                i,
            ) by {
                assert forall|other: int| 0 <= other < item implies #[trigger] hashes[other]
                    == before.hashes()[other] by {}
                if i < item {
                    let link = before.items.values()[i].1;
                    let bucket = bucket_of(before.hashes()[i], bucket_count);
                    assert(is_link_to_last(link, before.hashes(), bucket_count, bucket, i));
                } else {
                    assert(is_link_to_last(
                        before.last_items.values()[bucket as int],
                        before.hashes(),
                        bucket_count,
                        bucket as int,
                        i,
                    ));
                }
            }
        }
    }
}

} // verus!
