//! The sums of the sales of one store from one scan, and chunks of such sales that wait to be
//! added. The sums of a store are larger than what a core keeps close, and the sales of one
//! chunk are spread all over them. So chunks wait until there are many, and then their sales
//! are put in lists by the part of the sums that they are for, and each list is added on its
//! own: then most sales are for a slot next to one that another sale just needed.

use super::price_chunks::{PriceChunk, are_entries_of, rows_in_chunk};
use super::price_sums::{PriceEntry, PriceSums, is_entry_of};
use sql_semantics::facts::row_bags::{one_item_gets_more, rows_of_items};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many chunks of one store wait before they are added.
pub const CHUNKS_ADDED_AT_ONCE: usize = 64;

/// How many parts the slots of a store are in. The last one has all slots after those of the
/// others.
pub const PART_COUNT: usize = 128;

/// How many slots a part has is two to the power of this.
pub const PART_SHIFT: u32 = 12;

/// Sales of one store for one part of its slots.
pub struct PartEntries {
    pub entries: Vec<PriceEntry>,
    /// The sales as the plan has them.
    pub rows: Ghost<Seq<Row>>,
}

impl PartEntries {
    #[inline(always)]
    fn add(&mut self, entry: PriceEntry, Ghost(row): Ghost<Row>)
        ensures
            final(self).entries@ == old(self).entries@.push(entry),
            final(self).rows@ == old(self).rows@.push(row),
    {
        self.entries.push(entry);
        self.rows = Ghost(self.rows@.push(row));
    }

    /// Takes all sales out. The list keeps its memory for the next ones.
    fn clear(&mut self)
        ensures
            final(self).entries@.len() == 0,
            final(self).rows@.len() == 0,
    {
        self.entries.clear();
        self.rows = Ghost(Seq::empty());
    }
}

/// The sales of a list.
pub open spec fn rows_in_part() -> spec_fn(PartEntries) -> Rows {
    |part: PartEntries| part.rows@.to_multiset()
}

/// Whether there is a list for each part, with sales of the store.
pub open spec fn are_parts_of_store(parts: Seq<PartEntries>, store: int) -> bool {
    &&& parts.len() == PART_COUNT
    &&& forall|p: int|
        0 <= p < parts.len() ==> are_entries_of((#[trigger] parts[p]).entries@, parts[p].rows@, store)
}

/// Whether there is a list for each part, without sales.
pub open spec fn are_empty_parts(parts: Seq<PartEntries>) -> bool {
    &&& parts.len() == PART_COUNT
    &&& forall|p: int|
        0 <= p < parts.len() ==> (#[trigger] parts[p]).entries@.len() == 0 && parts[p].rows@.len() == 0
}

/// Whether each of the chunks has sales of the store.
pub open spec fn are_chunks_of_store(chunks: Seq<PriceChunk>, store: int) -> bool {
    forall|i: int|
        0 <= i < chunks.len() ==> are_entries_of(
            (#[trigger] chunks[i]).entries@,
            chunks[i].rows@,
            store,
        )
}

/// Lists without sales have no rows.
proof fn empty_parts_have_no_rows(parts: Seq<PartEntries>)
    requires
        forall|p: int| 0 <= p < parts.len() ==> (#[trigger] parts[p]).rows@.len() == 0,
    ensures
        rows_of_items(parts, rows_in_part()) == Multiset::<Row>::empty(),
    decreases parts.len(),
{
    if parts.len() > 0 {
        let earlier = parts.drop_last();
        assert forall|p: int| 0 <= p < earlier.len() implies (#[trigger] earlier[p]).rows@.len()
            == 0 by {
            assert(earlier[p] == parts[p]);
        }
        empty_parts_have_no_rows(earlier);
        assert(parts.last() == parts[parts.len() - 1]);
        assert(parts.last().rows@.to_multiset() =~= Multiset::<Row>::empty());
    }
}

/// The lists that the sales of chunks are put in before they are added. A worker has one set
/// of them for all its stores.
pub fn create_parts() -> (parts: Vec<PartEntries>)
    ensures
        are_empty_parts(parts@),
{
    let mut parts = Vec::new();
    for part in 0..PART_COUNT
        invariant
            parts@.len() == part,
            forall|p: int|
                0 <= p < parts@.len() ==> (#[trigger] parts@[p]).entries@.len() == 0
                    && parts@[p].rows@.len() == 0,
    {
        parts.push(PartEntries { entries: Vec::new(), rows: Ghost(Seq::empty()) });
    }
    parts
}

/// Puts each sale of a chunk in the list of the part that its slot is in.
fn split_chunk(chunk: &PriceChunk, parts: &mut Vec<PartEntries>, Ghost(store): Ghost<int>)
    requires
        are_parts_of_store(old(parts)@, store),
        are_entries_of(chunk.entries@, chunk.rows@, store),
    ensures
        are_parts_of_store(final(parts)@, store),
        rows_of_items(final(parts)@, rows_in_part()) == rows_of_items(
            old(parts)@,
            rows_in_part(),
        ).add(chunk.rows@.to_multiset()),
{
    let ghost given = rows_of_items(parts@, rows_in_part());
    let ghost rows = chunk.rows@;
    let entry_count = chunk.entries.len();
    proof {
        assert(rows.take(0) =~= Seq::<Row>::empty());
        assert(given.add(Multiset::<Row>::empty()) =~= given);
    }
    for j in 0..entry_count
        invariant
            entry_count == chunk.entries@.len(),
            rows == chunk.rows@,
            are_entries_of(chunk.entries@, rows, store),
            are_parts_of_store(parts@, store),
            rows_of_items(parts@, rows_in_part()) == given.add(rows.take(j as int).to_multiset()),
    {
        let entry = chunk.entries[j];
        let part = (entry.slot >> PART_SHIFT) as usize;
        let part = if part < PART_COUNT {
            part
        } else {
            PART_COUNT - 1
        };
        let ghost before = parts@;
        let ghost row = rows[j as int];
        assert(is_entry_of(entry, row, store));
        parts[part].add(entry, Ghost(row));
        proof {
            let after = parts@;
            let more = Multiset::singleton(row);
            let earlier = rows.take(j as int).to_multiset();
            assert(after =~= before.update(part as int, after[part as int]));
            assert(before[part as int].rows@.push(row).to_multiset()
                =~= before[part as int].rows@.to_multiset().add(more));
            one_item_gets_more(before, after, part as int, rows_in_part(), more);
            assert(rows.take(j + 1) =~= rows.take(j as int).push(row));
            assert(given.add(earlier).add(more) =~= given.add(earlier.insert(row)));
            assert forall|p: int| 0 <= p < after.len() implies are_entries_of(
                (#[trigger] after[p]).entries@,
                after[p].rows@,
                store,
            ) by {
                if p != part {
                    assert(after[p] == before[p]);
                } else {
                    assert(are_entries_of(before[p].entries@, before[p].rows@, store));
                }
            }
        }
    }
    proof {
        assert(rows.take(entry_count as int) =~= rows);
    }
}

pub struct WaitingSums {
    pub sums: PriceSums,
    pub waiting: Vec<PriceChunk>,
}

impl WaitingSums {
    /// The sales that were added, and those that wait.
    pub open spec fn rows(&self) -> Rows {
        self.sums.rows@.add(rows_of_items(self.waiting@, rows_in_chunk()))
    }

    /// Whether the sums are right, and the chunks that wait have sales of the store.
    pub open spec fn is_right(&self, store: int) -> bool {
        &&& self.sums.is_right(store)
        &&& are_chunks_of_store(self.waiting@, store)
    }

    /// Whether every sale was added.
    pub open spec fn has_all_added(&self) -> bool {
        self.waiting@.len() == 0
    }

    pub fn new() -> (sums: Self)
        ensures
            forall|store: int| sums.is_right(store),
            sums.rows() == Multiset::<Row>::empty(),
            sums.has_all_added(),
    {
        let sums = WaitingSums { sums: PriceSums::new(), waiting: Vec::new() };
        proof {
            assert(sums.rows() =~= Multiset::<Row>::empty());
        }
        sums
    }

    /// If no chunk waits, the sums are of all sales.
    pub proof fn nothing_waits(&self)
        requires
            self.has_all_added(),
        ensures
            self.rows() == self.sums.rows@,
    {
        assert(self.rows() =~= self.sums.rows@);
    }

    /// Adds the sales of the chunks that wait: they are put in the lists of their parts, and
    /// then the sales of each list are added. Fails with what is wrong if the key of an item is
    /// too large, or if a sum gets too large.
    pub fn add_waiting(&mut self, parts: &mut Vec<PartEntries>, Ghost(store): Ghost<int>) -> (result:
        Result<(), &'static str>)
        requires
            old(self).is_right(store),
            are_empty_parts(old(parts)@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(store)
                &&& final(self).rows() == old(self).rows()
                &&& final(self).has_all_added()
                &&& are_empty_parts(final(parts)@)
            },
    {
        let ghost added = self.sums.rows@;
        let mut chunks = Vec::new();
        core::mem::swap(&mut self.waiting, &mut chunks);
        let ghost waiting_rows = rows_of_items(chunks@, rows_in_chunk());
        proof {
            empty_parts_have_no_rows(parts@);
            assert(chunks@.take(0) =~= Seq::<PriceChunk>::empty());
        }
        let chunk_count = chunks.len();
        for i in 0..chunk_count
            invariant
                chunk_count == chunks@.len(),
                are_chunks_of_store(chunks@, store),
                are_parts_of_store(parts@, store),
                rows_of_items(parts@, rows_in_part()) == rows_of_items(
                    chunks@.take(i as int),
                    rows_in_chunk(),
                ),
        {
            assert(are_entries_of(chunks@[i as int].entries@, chunks@[i as int].rows@, store));
            split_chunk(&chunks[i], parts, Ghost(store));
            proof {
                assert(chunks@.take(i + 1).drop_last() =~= chunks@.take(i as int));
                assert(chunks@.take(i + 1).last() == chunks@[i as int]);
            }
        }
        proof {
            assert(chunks@.take(chunk_count as int) =~= chunks@);
            assert(self.sums.rows@.add(waiting_rows) == added.add(waiting_rows));
        }
        for part in 0..PART_COUNT
            invariant
                self.waiting@.len() == 0,
                self.sums.is_right(store),
                are_parts_of_store(parts@, store),
                forall|p: int|
                    0 <= p < part ==> (#[trigger] parts@[p]).entries@.len() == 0
                        && parts@[p].rows@.len() == 0,
                self.sums.rows@.add(rows_of_items(parts@, rows_in_part())) == added.add(
                    waiting_rows,
                ),
        {
            let ghost before = parts@;
            let ghost summed = self.sums.rows@;
            assert(are_entries_of(before[part as int].entries@, before[part as int].rows@, store));
            self.sums.add_entries(
                &parts[part].entries,
                Ghost(before[part as int].rows@),
                Ghost(store),
            )?;
            parts[part].clear();
            proof {
                let after = parts@;
                let more = before[part as int].rows@.to_multiset();
                let left = rows_of_items(after, rows_in_part());
                assert(after =~= before.update(part as int, after[part as int]));
                assert(before =~= after.update(part as int, before[part as int]));
                assert(rows_in_part()(after[part as int]) =~= Multiset::<Row>::empty());
                assert(rows_in_part()(before[part as int]) =~= rows_in_part()(
                    after[part as int],
                ).add(more));
                one_item_gets_more(after, before, part as int, rows_in_part(), more);
                assert(summed.add(more).add(left) =~= summed.add(left.add(more)));
                assert forall|p: int| 0 <= p < after.len() implies are_entries_of(
                    (#[trigger] after[p]).entries@,
                    after[p].rows@,
                    store,
                ) by {
                    if p != part {
                        assert(after[p] == before[p]);
                    }
                }
                assert forall|p: int| 0 <= p < part + 1 implies (#[trigger] after[p]).entries@.len()
                    == 0 && after[p].rows@.len() == 0 by {
                    if p != part {
                        assert(after[p] == before[p]);
                    }
                }
            }
        }
        proof {
            empty_parts_have_no_rows(parts@);
            let summed = self.sums.rows@;
            assert(summed.add(Multiset::<Row>::empty()) =~= summed);
            self.nothing_waits();
        }
        Ok(())
    }

    /// Takes in sales of the store, and adds all that wait once there are enough of them.
    pub fn add_chunk(
        &mut self,
        chunk: PriceChunk,
        parts: &mut Vec<PartEntries>,
        Ghost(store): Ghost<int>,
    ) -> (result: Result<(), &'static str>)
        requires
            old(self).is_right(store),
            are_entries_of(chunk.entries@, chunk.rows@, store),
            are_empty_parts(old(parts)@),
        ensures
            result is Ok ==> {
                &&& final(self).is_right(store)
                &&& final(self).rows() == old(self).rows().add(chunk.rows@.to_multiset())
                &&& are_empty_parts(final(parts)@)
            },
    {
        let ghost before = *self;
        let ghost more = chunk.rows@.to_multiset();
        let ghost taken = chunk;
        self.waiting.push(chunk);
        proof {
            let earlier = rows_of_items(before.waiting@, rows_in_chunk());
            assert(self.waiting@.drop_last() =~= before.waiting@);
            assert(self.waiting@.last() == taken);
            assert(before.sums.rows@.add(earlier.add(more)) =~= before.sums.rows@.add(earlier).add(
                more,
            ));
            assert forall|i: int| 0 <= i < self.waiting@.len() implies are_entries_of(
                (#[trigger] self.waiting@[i]).entries@,
                self.waiting@[i].rows@,
                store,
            ) by {
                if i < before.waiting@.len() {
                    assert(self.waiting@[i] == before.waiting@[i]);
                }
            }
        }
        if self.waiting.len() >= CHUNKS_ADDED_AT_ONCE {
            self.add_waiting(parts, Ghost(store))?;
        }
        Ok(())
    }
}

} // verus!
