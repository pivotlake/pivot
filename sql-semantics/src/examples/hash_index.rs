//! Finds the groups that can have a key, by the hash of the key.

use vstd::prelude::*;

verus! {

/// Numbers items `0`, `1` and so on, and finds them by their hash.
pub struct HashIndex {
    /// The items of each bucket. An item is in the bucket of its hash.
    buckets: Vec<Vec<usize>>,
    /// The hash of each item.
    hashes: Vec<u64>,
}

impl HashIndex {
    pub closed spec fn hashes(&self) -> Seq<u64> {
        self.hashes@
    }

    pub closed spec fn is_consistent(&self) -> bool {
        &&& self.buckets.len() > 0
        &&& are_in_their_buckets(self.buckets@, self.hashes@, self.hashes.len() as int)
    }

    pub fn create() -> (index: Self)
        ensures
            index.is_consistent(),
            index.hashes() == Seq::<u64>::empty(),
    {
        HashIndex { buckets: create_buckets(16), hashes: Vec::new() }
    }

    /// The items that may have `hash`, in order. Others can be among them.
    pub fn list_candidates(&self, hash: u64) -> (candidates: &Vec<usize>)
        requires
            self.is_consistent(),
        ensures
            forall|item: int|
                0 <= item < self.hashes().len() && #[trigger] self.hashes()[item] == hash
                    ==> candidates@.contains(item as usize),
            forall|i: int|
                0 <= i < candidates.len() ==> #[trigger] candidates[i] < self.hashes().len(),
            forall|i: int, j: int| 0 <= i < j < candidates.len() ==> candidates[i] < candidates[j],
    {
        &self.buckets[(hash % self.buckets.len() as u64) as usize]
    }

    /// Adds the next item.
    pub fn add(&mut self, hash: u64)
        requires
            old(self).is_consistent(),
        ensures
            final(self).is_consistent(),
            final(self).hashes() == old(self).hashes().push(hash),
    {
        if self.hashes.len() >= self.buckets.len() && self.buckets.len() <= usize::MAX / 2 {
            self.double_buckets();
        }
        let item = self.hashes.len();
        let ghost before = self.hashes@;
        put_in_bucket(&mut self.buckets, Ghost(before), item, hash);
        self.hashes.push(hash);
        assert(self.hashes@.take(item as int) =~= before);
        assert(are_in_their_buckets(self.buckets@, before.push(hash), item + 1));
    }

    fn double_buckets(&mut self)
        requires
            old(self).is_consistent(),
            old(self).buckets.len() <= usize::MAX / 2,
        ensures
            final(self).is_consistent(),
            final(self).hashes() == old(self).hashes(),
    {
        let mut buckets = create_buckets(self.buckets.len() * 2);
        for item in 0..self.hashes.len()
            invariant
                buckets.len() > 0,
                are_in_their_buckets(buckets@, self.hashes@.take(item as int), item as int),
                self.hashes == old(self).hashes,
        {
            put_in_bucket(&mut buckets, Ghost(self.hashes@.take(item as int)), item, self.hashes[item]);
            assert(self.hashes@.take(item as int).push(self.hashes[item as int])
                =~= self.hashes@.take(item + 1));
        }
        assert(self.hashes@.take(self.hashes.len() as int) =~= self.hashes@);
        self.buckets = buckets;
    }
}

/// Whether each of the first `count` items is in the bucket of its hash, and no other item
/// is in any. The items of a bucket are in order.
spec fn are_in_their_buckets(buckets: Seq<Vec<usize>>, hashes: Seq<u64>, count: int) -> bool {
    &&& count <= hashes.len()
    &&& forall|item: int|
        0 <= item < count ==> (#[trigger] buckets[hashes[item] as int % buckets.len() as int])@.contains(item as usize)
    &&& forall|bucket: int, i: int|
        0 <= bucket < buckets.len() && 0 <= i < buckets[bucket].len()
            ==> #[trigger] buckets[bucket]@[i] < count
    &&& forall|bucket: int, i: int, j: int|
        0 <= bucket < buckets.len() && 0 <= i < j < buckets[bucket].len()
            ==> #[trigger] buckets[bucket]@[i] < #[trigger] buckets[bucket]@[j]
}

fn create_buckets(count: usize) -> (buckets: Vec<Vec<usize>>)
    ensures
        buckets.len() == count,
        forall|bucket: int| 0 <= bucket < count ==> (#[trigger] buckets[bucket]).len() == 0,
{
    let mut buckets: Vec<Vec<usize>> = Vec::with_capacity(count);
    for i in 0..count
        invariant
            buckets.len() == i,
            forall|bucket: int| 0 <= bucket < i ==> (#[trigger] buckets[bucket]).len() == 0,
    {
        buckets.push(Vec::new());
    }
    buckets
}

/// Adds the item after those that `hashes` are for.
fn put_in_bucket(buckets: &mut Vec<Vec<usize>>, hashes: Ghost<Seq<u64>>, item: usize, hash: u64)
    requires
        old(buckets).len() > 0,
        item == hashes@.len(),
        are_in_their_buckets(old(buckets)@, hashes@, item as int),
    ensures
        final(buckets).len() == old(buckets).len(),
        are_in_their_buckets(final(buckets)@, hashes@.push(hash), item + 1),
{
    let bucket = (hash % buckets.len() as u64) as usize;
    let ghost before = buckets@;
    let ghost all = hashes@.push(hash);
    buckets[bucket].push(item);
    proof {
        assert(buckets[bucket as int]@ == before[bucket as int]@.push(item));
        assert(buckets[bucket as int]@[before[bucket as int].len() as int] == item);
        assert forall|other: int| 0 <= other < item + 1 implies (
        #[trigger] buckets[all[other] as int % buckets.len() as int])@.contains(other as usize) by {
            if other < item {
                let b = hashes@[other] as int % before.len() as int;
                assert(before[b]@.contains(other as usize));
                let i = before[b]@.index_of(other as usize);
                assert(buckets[b]@[i] == other);
            }
        }
        assert forall|b: int, i: int|
            0 <= b < buckets.len() && 0 <= i < buckets[b].len() implies #[trigger] buckets[b]@[i]
            < item + 1 by {
            if b != bucket || i < before[b].len() {
                assert(before[b]@[i] < item);
            }
        }
        assert forall|b: int, i: int, j: int|
            0 <= b < buckets.len() && 0 <= i < j < buckets[b].len() implies #[trigger] buckets[b]@[i]
            < #[trigger] buckets[b]@[j] by {
            assert(before[b]@[i] < item);
            if b != bucket || j < before[b].len() {
                assert(before[b]@[i] < before[b]@[j]);
            }
        }
    }
}

pub open spec fn hash_of_bytes(bytes: Seq<u8>) -> u64
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        0xcbf2_9ce4_8422_2325
    } else {
        (hash_of_bytes(bytes.drop_last()) ^ (bytes.last() as u64)).wrapping_mul(0x100_0000_01b3)
    }
}

/// The same bytes have the same hash. That others rarely have it too is not proved: the
/// index only gets slower if they do.
pub fn hash_bytes(bytes: &[u8]) -> (hash: u64)
    ensures
        hash == hash_of_bytes(bytes@),
{
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    assert(bytes@.take(0) =~= Seq::empty());
    for i in 0..bytes.len()
        invariant
            hash == hash_of_bytes(bytes@.take(i as int)),
    {
        assert(bytes@.take(i + 1).drop_last() =~= bytes@.take(i as int));
        hash = (hash ^ (bytes[i] as u64)).wrapping_mul(0x100_0000_01b3);
    }
    assert(bytes@.take(bytes.len() as int) =~= bytes@);
    hash
}

pub fn are_same_bytes(left: &[u8], right: &[u8]) -> (is_same: bool)
    ensures
        is_same == (left@ == right@),
{
    if left.len() != right.len() {
        return false;
    }
    for i in 0..left.len()
        invariant
            left.len() == right.len(),
            left@.take(i as int) =~= right@.take(i as int),
    {
        if left[i] != right[i] {
            return false;
        }
    }
    assert(left@.take(left.len() as int) =~= left@);
    assert(right@.take(right.len() as int) =~= right@);
    true
}

} // verus!
