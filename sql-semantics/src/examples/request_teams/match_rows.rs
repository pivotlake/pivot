//! Finds the rows of two tables that have the same key.

use super::super::hash_index::HashIndex;
use super::keyed_rows::KeyedRow;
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

    pub fn create() -> (rows: Self)
        ensures
            rows.is_right(),
            rows.rows@ == Seq::<R>::empty(),
    {
        let rows = RowsByKey { rows: Vec::new(), index: HashIndex::create() };
        assert(hashes_of(rows.rows@) =~= Seq::empty());
        rows
    }

    pub fn add(&mut self, row: R)
        requires
            old(self).is_right(),
        ensures
            final(self).is_right(),
            final(self).rows@ == old(self).rows@.push(row),
    {
        let key = row.read_key() as u64;
        let product = key.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.index.add(product ^ (product >> 32));
        self.rows.push(row);
        assert(hashes_of(self.rows@) =~= hashes_of(old(self).rows@).push(hash_of_key(row.key())));
    }

    /// Adds all of `rows` after those that are there.
    pub fn add_all(&mut self, rows: Vec<R>)
        requires
            old(self).is_right(),
        ensures
            final(self).is_right(),
            final(self).rows@ == old(self).rows@ + rows@,
    {
        let ghost before = self.rows@;
        assert(before + rows@.take(0) =~= before);
        for row in iter: rows
            invariant
                self.is_right(),
                self.rows@ == before + iter.seq().take(iter.index@),
        {
            self.add(row);
            assert(self.rows@ =~= before + iter.seq().take(iter.index@ + 1));
        }
        assert(self.rows@ =~= before + rows@);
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
        let candidates = self.index.list_candidates(product ^ (product >> 32));
        let ghost before = pairs@;
        let ghost some = left@.take(i as int);
        let ghost more = left@.take(i + 1);
        for c in 0..candidates.len()
            invariant
                self.is_right(),
                i < left.len(),
                key == left[i as int].key(),
                some == left@.take(i as int),
                more == left@.take(i + 1),
                are_all_matches(before, some, self.rows@),
                before.is_prefix_of(pairs@),
                are_matches(pairs@, more, self.rows@),
                forall|k: int| 0 <= k < candidates.len() ==> #[trigger] candidates[k]
                    < self.rows.len(),
                forall|k: int, l: int|
                    0 <= k < l < candidates.len() ==> candidates[k] < candidates[l],
                forall|k: int|
                    0 <= k < c && self.rows[candidates[k] as int].key() == key
                        ==> pairs@.contains((i, #[trigger] candidates[k])),
                forall|p: int|
                    before.len() <= p < pairs.len() ==> (#[trigger] pairs@[p]).0 == i
                        && is_among_first(candidates@, c as int, pairs@[p].1),
        {
            let j = candidates[c];
            let ghost earlier = pairs@;
            if self.rows[j].read_key() == key {
                pairs.push((i, j));
                proof {
                    assert(!earlier.contains((i, j))) by {
                        if earlier.contains((i, j)) {
                            let p = earlier.index_of((i, j));
                            if p < before.len() {
                                assert(before[p] == (i, j));
                            } else {
                                assert(is_among_first(candidates@, c as int, earlier[p].1));
                            }
                        }
                    }
                    assert(pairs@[earlier.len() as int] == (i, j));
                    assert forall|k: int|
                        0 <= k < c + 1 && self.rows[candidates[k] as int].key()
                            == key implies pairs@.contains((i, #[trigger] candidates[k])) by {
                        if k < c {
                            let p = earlier.index_of((i, candidates[k]));
                            assert(pairs@[p] == (i, candidates[k]));
                        }
                    }
                }
            }
            proof {
                assert forall|p: int| before.len() <= p < pairs.len() implies (
                #[trigger] pairs@[p]).0 == i && is_among_first(
                    candidates@,
                    c + 1,
                    pairs@[p].1,
                ) by {
                    if p < earlier.len() {
                        assert(pairs@[p] == earlier[p]);
                        let k = choose|k: int|
                            0 <= k < c && #[trigger] candidates@[k] == earlier[p].1;
                        assert(candidates@[k] == pairs@[p].1);
                    } else {
                        assert(candidates@[c as int] == pairs@[p].1);
                    }
                }
            }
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
                    assert(candidates@.contains(j as int as usize));
                    let k = candidates@.index_of(j);
                    assert(candidates[k] == j);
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

/// Whether `item` is one of the first `count` candidates.
spec fn is_among_first(candidates: Seq<usize>, count: int, item: usize) -> bool {
    exists|k: int| 0 <= k < count && #[trigger] candidates[k] == item
}

spec fn hashes_of<R: KeyedRow>(rows: Seq<R>) -> Seq<u64> {
    rows.map_values(|row: R| hash_of_key(row.key()))
}

/// Turns the pairs around, so that the right row of each comes first.
pub fn swap_pairs(pairs: &Vec<(usize, usize)>) -> (swapped: Vec<(usize, usize)>)
    ensures
        swapped@ == swapped_pairs(pairs@),
{
    let mut swapped = Vec::with_capacity(pairs.len());
    for p in 0..pairs.len()
        invariant
            swapped@ == swapped_pairs(pairs@.take(p as int)),
    {
        let (i, j) = pairs[p];
        swapped.push((j, i));
        assert(swapped@ =~= swapped_pairs(pairs@.take(p + 1)));
    }
    assert(pairs@.take(pairs.len() as int) =~= pairs@);
    swapped
}

pub open spec fn swapped_pairs(pairs: Seq<(usize, usize)>) -> Seq<(usize, usize)> {
    pairs.map_values(|pair: (usize, usize)| (pair.1, pair.0))
}

pub proof fn swapped_matches_are_matches<L: KeyedRow, R: KeyedRow>(
    pairs: Seq<(usize, usize)>,
    left: Seq<L>,
    right: Seq<R>,
)
    requires
        are_all_matches(pairs, left, right),
    ensures
        are_all_matches(swapped_pairs(pairs), right, left),
{
    let swapped = swapped_pairs(pairs);
    assert forall|p: int, q: int| 0 <= p < q < swapped.len() implies swapped[p] != swapped[q] by {
        assert(pairs[p] != pairs[q]);
    }
    assert forall|p: int| 0 <= p < swapped.len() implies {
        let (j, i) = #[trigger] swapped[p];
        &&& j < right.len()
        &&& i < left.len()
        &&& right[j as int].key() == left[i as int].key()
    } by {
        assert(swapped[p] == (pairs[p].1, pairs[p].0));
    }
    assert forall|j: usize, i: usize|
        j < right.len() && i < left.len() && right[j as int].key()
            == left[i as int].key() implies #[trigger] swapped.contains((j, i)) by {
        assert(pairs.contains((i, j)));
        assert(swapped[pairs.index_of((i, j))] == (j, i));
    }
}

} // verus!
