//! Finds the rows of two tables that have the same key.

use super::super::hash_index::HashIndex;
#[cfg(verus_only)]
use super::super::hash_index::is_last_with_hash;
use super::keyed_rows::KeyedRow;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::OperatorError;
use vstd::prelude::*;

verus! {

pub open spec fn hash_of_key(key: i64) -> u64 {
    let product = (key as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    product ^ (product >> 32)
}

/// Rows that can be found by their key.
pub struct RowsByKey<R: KeyedRow> {
    pub rows: Vec<R>,
    pub index: HashIndex,
}

/// Whether `pairs` has the positions of every left and right row with the same key, each pair
/// once.
pub open spec fn are_all_matches<L: KeyedRow, R: KeyedRow>(
    pairs: Seq<(usize, usize)>,
    left: Seq<L>,
    right: Seq<R>,
) -> bool {
    &&& are_matches(pairs, left, right)
    &&& forall|i: usize, j: usize|
        i < left.len() && j < right.len() && left[i as int].key() == right[j as int].key()
            ==> #[trigger] pairs.contains((i, j))
}

pub open spec fn are_matches<L: KeyedRow, R: KeyedRow>(
    pairs: Seq<(usize, usize)>,
    left: Seq<L>,
    right: Seq<R>,
) -> bool {
    &&& pairs.no_duplicates()
    &&& forall|p: int|
        0 <= p < pairs.len() ==> {
            let (i, j) = #[trigger] pairs[p];
            &&& i < left.len()
            &&& j < right.len()
            &&& left[i as int].key() == right[j as int].key()
        }
}

impl<R: KeyedRow> RowsByKey<R> {
    pub closed spec fn is_right(&self) -> bool {
        &&& self.index.is_consistent()
        &&& self.index.hashes() == hashes_of(self.rows@)
    }

    pub fn new(allocator: &mut SlabAllocator) -> (rows: Self)
        ensures
            rows.is_right(),
            rows.rows@ == Seq::<R>::empty(),
    {
        let rows = RowsByKey { rows: Vec::new(), index: HashIndex::new(allocator) };
        assert(hashes_of(rows.rows@) =~= Seq::empty());
        rows
    }

    pub fn add(&mut self, allocator: &mut SlabAllocator, row: R) -> (result: Result<
        (),
        OperatorError,
    >)
        requires
            old(self).is_right(),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).rows@ == old(self).rows@.push(row)
            },
    {
        let key = row.read_key() as u64;
        let product = key.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.index.add(allocator, product ^ (product >> 32))?;
        self.rows.push(row);
        assert(hashes_of(self.rows@) =~= hashes_of(old(self).rows@).push(hash_of_key(row.key())));
        Ok(())
    }

    /// Adds all of `rows` after those that are there.
    pub fn add_all(&mut self, allocator: &mut SlabAllocator, rows: Vec<R>) -> (result: Result<
        (),
        OperatorError,
    >)
        requires
            old(self).is_right(),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).rows@ == old(self).rows@ + rows@
            },
    {
        let ghost before = self.rows@;
        assert(before + rows@.take(0) =~= before);
        for row in iter: rows
            invariant
                self.is_right(),
                self.rows@ == before + iter.seq().take(iter.index@),
        {
            self.add(allocator, row)?;
            assert(self.rows@ =~= before + iter.seq().take(iter.index@ + 1));
        }
        assert(self.rows@ =~= before + rows@);
        Ok(())
    }

    /// Finds the matches of row `i` of `left`, after those of the rows before it.
    fn find_matches_of<L: KeyedRow>(
        &self,
        left: &Vec<L>,
        i: usize,
        pairs: &mut Vec<(usize, usize)>,
    )
        requires
            self.is_right(),
            i < left.len(),
            are_all_matches(old(pairs)@, left@.take(i as int), self.rows@),
        ensures
            are_all_matches(final(pairs)@, left@.take(i + 1), self.rows@),
    {
        let key = left[i].read_key();
        let product = (key as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let hash = product ^ (product >> 32);
        let mut candidate = self.index.find_last(hash);
        let ghost before = pairs@;
        let ghost some = left@.take(i as int);
        let ghost more = left@.take(i + 1);
        let ghost mut end = self.rows@.len() as int;
        while let Some(j) = candidate
            invariant
                self.is_right(),
                i < left.len(),
                key == left[i as int].key(),
                hash == hash_of_key(key),
                some == left@.take(i as int),
                more == left@.take(i + 1),
                end <= self.rows.len(),
                is_last_with_hash(candidate, hashes_of(self.rows@), hash, end),
                are_all_matches(before, some, self.rows@),
                before.is_prefix_of(pairs@),
                are_matches(pairs@, more, self.rows@),
                forall|other: usize|
                    end <= other < self.rows.len() && self.rows[other as int].key() == key
                        ==> #[trigger] pairs@.contains((i, other)),
                forall|p: int|
                    before.len() <= p < pairs.len() ==> (#[trigger] pairs@[p]).0 == i && end
                        <= pairs@[p].1,
            ensures
                candidate is None,
            decreases end,
        {
            let ghost earlier = pairs@;
            if self.rows[j].read_key() == key {
                pairs.push((i, j));
                proof {
                    assert(!earlier.contains((i, j))) by {
                        if earlier.contains((i, j)) {
                            let p = earlier.index_of((i, j));
                            assert(p < before.len() ==> before[p] == (i, j));
                        }
                    }
                    assert(pairs@[earlier.len() as int] == (i, j));
                }
            }
            proof {
                assert forall|other: usize|
                    j <= other < self.rows.len() && self.rows[other as int].key()
                        == key implies #[trigger] pairs@.contains((i, other)) by {
                    assert(hashes_of(self.rows@)[other as int] == hash);
                    if end <= other {
                        assert(earlier.contains((i, other)));
                        let p = earlier.index_of((i, other));
                        assert(pairs@[p] == (i, other));
                    }
                }
                assert forall|p: int| before.len() <= p < pairs.len() implies (
                #[trigger] pairs@[p]).0 == i && j <= pairs@[p].1 by {
                    if p < earlier.len() {
                        assert(pairs@[p] == earlier[p]);
                    }
                }
                end = j as int;
            }
            candidate = self.index.find_before(j, hash);
        }
        proof {
            assert forall|l: usize, j: usize|
                l < more.len() && j < self.rows.len() && more[l as int].key()
                    == self.rows[j as int].key() implies #[trigger] pairs@.contains((l, j)) by {
                if l < i {
                    assert(some[l as int].key() == self.rows[j as int].key());
                    assert(before.contains((l, j)));
                    assert(pairs@[before.index_of((l, j))] == (l, j));
                } else {
                    assert(hashes_of(self.rows@)[j as int] == hash_of_key(key));
                }
            }
        }
    }

    /// Finds all pairs of a row of `left` and one of these rows with the same key.
    pub fn find_matches<L: KeyedRow>(&self, left: &Vec<L>) -> (pairs: Vec<(usize, usize)>)
        requires
            self.is_right(),
        ensures
            are_all_matches(pairs@, left@, self.rows@),
    {
        let mut pairs: Vec<(usize, usize)> = Vec::new();
        for i in 0..left.len()
            invariant
                self.is_right(),
                are_all_matches(pairs@, left@.take(i as int), self.rows@),
        {
            self.find_matches_of(left, i, &mut pairs);
        }
        assert(left@.take(left.len() as int) =~= left@);
        pairs
    }
}

spec fn hashes_of<R: KeyedRow>(rows: Seq<R>) -> Seq<u64> {
    rows.map_values(|row: R| hash_of_key(row.key()))
}

} // verus!
